#include "service/features/collector/connection/route_registry.h"

#include <chrono>
#include <exception>
#include <iterator>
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
    : redis_(std::move(redis)), uuidState_(uuidState), identity_(identity), workerInstanceId_(workerInstanceId), connections_(connections), close_(std::move(close)), index_(connections) {}

ruvia::task<bool> RouteRegistry::bind(const ProtocolAction& action, std::uint64_t epoch) {
    const auto* connection = connections_.network(action.connectionId);
    if (stopping_ || !connection || connection->sessionEpoch != epoch || connections_.session(action.connectionId) != epoch) {
        co_return false;
    }
    // 先登记清理身份：Redis 已执行但回复丢失、或停止取消绑定任务时仍能 CAS 清理。
    index_.routes_[action.connectionId][epoch].codesByDeviceId_.try_emplace(action.deviceId);
    co_await registerDevice(action, epoch, connection->linkId);
    if (!stopping_ && connections_.live(action.connectionId, epoch) &&
        confirm(action.connectionId, { .deviceId = action.deviceId, .deviceCode = action.deviceCode, .sessionEpoch = epoch })) {
        co_return true;
    }
    co_await offline(action.deviceId, action.connectionId, epoch, "connection_closed_during_registration");
    forget(action.connectionId, action.deviceId, epoch);
    co_return false;
}

bool RouteRegistry::confirm(std::string_view connectionId, DeviceBinding binding) {
    const auto bound = index_.routes_.find(connectionId);
    if (bound == index_.routes_.end() || connections_.session(connectionId) != binding.sessionEpoch) {
        return false;
    }
    const auto session = bound->second.find(binding.sessionEpoch);
    if (session == bound->second.end()) {
        return false;
    }
    auto& devices = session->second.codesByDeviceId_;
    const auto device = devices.find(binding.deviceId);
    if (device == devices.end()) {
        return false;
    }
    device->second.emplace(binding.deviceCode);
    // Redis 已用新的代次覆盖同一设备，旧代次不再承担它的清理责任。
    for (auto previous = bound->second.begin(); previous != session;) {
        auto& retired = previous->second.codesByDeviceId_;
        if (const auto old = retired.find(binding.deviceId); old != retired.end()) {
            retired.erase(old);
        }
        previous = retired.empty() ? bound->second.erase(previous) : std::next(previous);
    }
    return true;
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
    const auto bound = index_.routes_.find(connectionId);
    if (bound == index_.routes_.end()) {
        return;
    }
    auto& sessions = bound->second;
    const auto current = sessions.find(epoch);
    if (current == sessions.end()) {
        return;
    }
    auto& devices = current->second.codesByDeviceId_;
    if (const auto device = devices.find(deviceId); device != devices.end()) {
        devices.erase(device);
    }
    if (devices.empty()) {
        sessions.erase(current);
        if (sessions.empty()) {
            index_.routes_.erase(bound);
        }
    }
}

ruvia::task<void> RouteRegistry::renew() {
    std::vector<std::tuple<std::string, std::string, std::uint64_t>> live;
    live.reserve(index_.routes_.size());
    for (const auto& [connectionId, sessions] : index_.routes_) {
        const auto* network = connections_.network(connectionId);
        if (!network) {
            continue;
        }
        const auto session = sessions.find(network->sessionEpoch);
        if (session == sessions.end()) {
            continue;
        }
        for (const auto& [deviceId, code] : session->second.codesByDeviceId_) {
            if (code) {
                live.emplace_back(connectionId, deviceId, network->sessionEpoch);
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
    const auto bound = index_.routes_.find(refresh.connectionId);
    if (bound == index_.routes_.end()) {
        co_return;
    }
    std::set<std::string_view> retained;
    for (const auto& action : refresh.startedActions) {
        if (action.kind == ProtocolActionKind::BindDevice) {
            retained.insert(action.deviceId);
        }
    }
    // 新代次可能已经在处理入站报文，不能注销它刚刚登记的设备。
    std::vector<std::pair<std::string, std::uint64_t>> retired;
    for (const auto& [epoch, devices] : bound->second) {
        if (epoch >= refresh.sessionEpoch) {
            break;
        }
        for (const auto& [deviceId, code] : devices.codesByDeviceId_) {
            // 保留的设备在新绑定确认前仍需按旧代次清理（例如刷新中途停机）。
            if (!retained.contains(deviceId)) {
                retired.emplace_back(deviceId, epoch);
            }
        }
    }
    for (const auto& [deviceId, epoch] : retired) {
        co_await offline(deviceId, refresh.connectionId, epoch, "configuration_reloaded");
        forget(refresh.connectionId, deviceId, epoch);
    }
}

ruvia::task<void> RouteRegistry::disconnect(std::string_view connectionId, std::uint64_t epoch, std::string_view reason) {
    const auto bound = index_.routes_.find(connectionId);
    if (bound == index_.routes_.end()) {
        co_return;
    }
    std::vector<std::pair<std::string, std::uint64_t>> devices;
    for (const auto& [generation, bindings] : bound->second) {
        if (generation > epoch) {
            break;
        }
        for (const auto& [deviceId, code] : bindings.codesByDeviceId_) {
            devices.emplace_back(deviceId, generation);
        }
    }
    for (const auto& [deviceId, generation] : devices) {
        try {
            co_await offline(deviceId, connectionId, generation, reason);
            forget(connectionId, deviceId, generation);
        } catch (const std::exception& error) {
            // 身份留待停止时重试；真实 socket 已移除，租约不会再续期并在 15 秒内过期。
            LOG_WARN << "[Collector] disconnected_route_cleanup_failed: " << error.what();
        } catch (...) {
            LOG_WARN << "[Collector] disconnected_route_cleanup_failed: unknown error";
        }
    }
}

ruvia::task<void> RouteRegistry::releaseAll() {
    for (const auto& [connectionId, sessions] : index_.routes_) {
        for (const auto& [epoch, devices] : sessions) {
            for (const auto& [deviceId, code] : devices.codesByDeviceId_) {
                try {
                    co_await offline(deviceId, connectionId, epoch, "local_closed");
                } catch (const std::exception& error) {
                    LOG_ERROR << "[Collector] shutdown_route_cleanup_failed: " << error.what();
                } catch (...) {
                    LOG_ERROR << "[Collector] shutdown_route_cleanup_failed: unknown error";
                }
            }
        }
    }
    index_.routes_.clear();
}

} // namespace service::collector
