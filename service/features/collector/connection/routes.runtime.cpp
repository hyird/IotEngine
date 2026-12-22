#include "service/features/collector/connection/routes.runtime.h"

#include <chrono>
#include <exception>
#include <set>
#include <tuple>
#include <utility>
#include <vector>

#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/features/collector/state/state.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::collector {

RouteRegistry::RouteRegistry(ruvia::redis_executor redis, common::UuidV7State& uuidState, const common::WorkerIdentity& identity, const std::string& workerInstanceId, const ConnectionRegistry& connections, Close close)
    : redis_(std::move(redis)), uuidState_(uuidState), identity_(identity), workerInstanceId_(workerInstanceId), connections_(connections), close_(std::move(close)) {}

ruvia::task<void> RouteRegistry::bind(const ProtocolAction& action) {
    const auto* connection = connections_.network(action.connectionId);
    if (!connection || connections_.session(action.connectionId) != connection->sessionEpoch) {
        co_return;
    }
    const auto epoch = connection->sessionEpoch;
    // 先登记清理身份：Redis 已执行但回复丢失、或停止取消绑定任务时仍能 CAS 清理。
    routes_[action.connectionId].insert_or_assign(action.deviceId, epoch);
    co_await registerDevice(action, epoch, connection->linkId);
    if (stopping_ || !connections_.live(action.connectionId, epoch) || connections_.session(action.connectionId) != epoch) {
        co_await offline(action.deviceId, action.connectionId, epoch, "connection_closed_during_registration");
        forget(action.connectionId, action.deviceId, epoch);
    }
}

ruvia::task<void> RouteRegistry::registerDevice(const ProtocolAction& action, std::uint64_t sessionEpoch, std::string linkId) {
    const auto owner = co_await CollectorStateProcessor::bindRoute(
        redis_,
        identity_.channels,
        action,
        sessionEpoch,
        identity_.index,
        workerInstanceId_,
        std::move(linkId),
        identity_.instanceId
    );
    const auto& oldWorker = owner.workerId;
    const auto& oldConnection = owner.connectionId;
    const auto worker = std::to_string(identity_.index);
    if (oldConnection.empty() || oldConnection == action.connectionId || oldWorker.empty()) {
        co_return;
    }
    const auto& oldInstance = owner.instanceId;
    if (oldWorker == worker && oldInstance == identity_.instanceId) {
        close_(oldConnection, "device_re_registered");
        co_return;
    }
    const std::vector<message::StreamField> fields{
        { "message_id", service::infra::nextUuidV7(uuidState_) },
        { "connection_id", oldConnection },
        { "device_code", action.deviceCode },
        { "reason", "device_re_registered" },
        { "created_at_ms", std::to_string(message::utcNowMilliseconds()) }
    };
    (void)co_await infra::redis::appendStreamEntry(
        redis_,
        identity_.channels,
        std::string(message::kControlStreamPrefix) + std::string(oldInstance) + ":" + oldWorker,
        fields,
        1000
    );
}

ruvia::task<void> RouteRegistry::offline(std::string_view deviceId, std::string_view connectionId, std::uint64_t epoch, std::string_view reason) {
    return CollectorStateProcessor::markDeviceOffline(redis_, identity_.channels, deviceId, connectionId, epoch, identity_.index, workerInstanceId_, reason, identity_.instanceId);
}

// Redis 操作可能让出执行权；不能让迟到的清理摘掉同一设备的新代次。
void RouteRegistry::forget(std::string_view connectionId, std::string_view deviceId, std::uint64_t epoch) {
    const auto bound = routes_.find(connectionId);
    if (bound == routes_.end()) {
        return;
    }
    auto& devices = bound->second;
    const auto current = devices.find(deviceId);
    if (current != devices.end() && current->second == epoch) {
        devices.erase(current);
        if (devices.empty()) {
            routes_.erase(bound);
        }
    }
}

ruvia::task<void> RouteRegistry::renew() {
    std::vector<std::tuple<std::string, std::string, std::uint64_t>> live;
    live.reserve(routes_.size());
    for (const auto& [connectionId, devices] : routes_) {
        const auto* network = connections_.network(connectionId);
        if (!network) {
            continue;
        }
        for (const auto& [deviceId, epoch] : devices) {
            if (epoch == network->sessionEpoch) {
                live.emplace_back(connectionId, deviceId, epoch);
            }
        }
    }
    if (live.empty()) {
        co_return;
    }
    const auto results = co_await CollectorStateProcessor::renewRoutesBatch(redis_.with_options({ .timeout_ = std::chrono::seconds(3) }), live, identity_.index, workerInstanceId_, identity_.instanceId);
    for (std::size_t index = 0; index < live.size(); ++index) {
        const auto& [connectionId, deviceId, epoch] = live[index];
        if (stopping_ || !connections_.live(connectionId, epoch)) {
            co_await offline(deviceId, connectionId, epoch, "connection_closed_during_renewal");
            forget(connectionId, deviceId, epoch);
        } else if (index >= results.size() || !results[index]) {
            close_(connectionId, "connection_route_lease_expired");
        }
    }
}

ruvia::task<void> RouteRegistry::refresh(const ProtocolSessionRefresh& refresh) {
    const auto bound = routes_.find(refresh.connectionId);
    if (bound == routes_.end()) {
        co_return;
    }
    std::set<std::string_view> retained;
    for (const auto& action : refresh.startedActions) {
        if (action.kind == ProtocolActionKind::BindDevice) {
            retained.insert(action.deviceId);
        }
    }
    const std::vector<std::pair<std::string, std::uint64_t>> devices(bound->second.begin(), bound->second.end());
    for (const auto& [deviceId, epoch] : devices) {
        if (!retained.contains(deviceId)) {
            co_await offline(deviceId, refresh.connectionId, epoch, "configuration_reloaded");
        }
        forget(refresh.connectionId, deviceId, epoch);
    }
}

ruvia::task<void> RouteRegistry::disconnect(std::string_view connectionId, std::string_view reason) {
    const auto bound = routes_.find(connectionId);
    if (bound == routes_.end()) {
        co_return;
    }
    const std::vector<std::pair<std::string, std::uint64_t>> devices(bound->second.begin(), bound->second.end());
    for (const auto& [deviceId, epoch] : devices) {
        try {
            co_await offline(deviceId, connectionId, epoch, reason);
            forget(connectionId, deviceId, epoch);
        } catch (const std::exception& error) {
            // 身份留待停止时重试；真实 socket 已移除，租约不会再续期并在 15 秒内过期。
            LOG_WARN << "[Collector] disconnected_route_cleanup_failed: " << error.what();
        } catch (...) {
            LOG_WARN << "[Collector] disconnected_route_cleanup_failed: unknown error";
        }
    }
}

ruvia::task<void> RouteRegistry::releaseAll() {
    for (const auto& [connectionId, devices] : routes_) {
        for (const auto& [deviceId, epoch] : devices) {
            try {
                co_await offline(deviceId, connectionId, epoch, "local_closed");
            } catch (const std::exception& error) {
                LOG_ERROR << "[Collector] shutdown_route_cleanup_failed: " << error.what();
            } catch (...) {
                LOG_ERROR << "[Collector] shutdown_route_cleanup_failed: unknown error";
            }
        }
    }
    routes_.clear();
}

} // namespace service::collector
