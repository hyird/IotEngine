#include "service/features/collector/collector.processor.h"

#include <stdexcept>
#include <utility>

#include "service/common/telemetry/derived_point.h"
#include "service/features/collector/collector.config.h"
#include "service/features/collector/mqtt/mqtt.protocol.h"
#include "service/features/derived/derived.processor.h"
#include "service/infra/logging/log.h"

namespace service::collector {

void ProtocolDefinition::validateLink(const LinkDefinition& link) const {
    if (link.protocol != name) {
        throw std::invalid_argument("protocol factory does not match link");
    }
    if (link.mode != "TCP Server" && link.mode != "TCP Client") {
        throw std::invalid_argument("unsupported collector link mode");
    }
    const auto capability = link.mode == "TCP Server" ? ProtocolCapability::TcpServer : ProtocolCapability::TcpClient;
    if (!capabilities.has(capability)) {
        throw std::invalid_argument(std::string(name) + " does not support " + link.mode + " links");
    }
}

std::shared_ptr<const RuntimeSnapshot> makeRuntimeSnapshot(RuntimeSnapshot snapshot) {
    snapshot.buildIndexes();
    mqtt::compileTargets(snapshot);
    snapshot.plans.clear();
    for (const auto& device : snapshot.devices) {
        if (device.calculationConfig.empty()) {
            continue;
        }
        try {
            if (auto plan = derived::DerivedPointProcessor::project(device.id, device.calculationConfig)) {
                snapshot.plans.emplace(device.id, std::move(plan));
            }
        } catch (const common::DerivedPointError& error) {
            // 派生依赖错误只停用该设备的计算，不中断其他设备和原始点位采集。
            LOG_WARN << "[Collector] derived_dependency_invalid: device_id=" << device.id << " " << error.what();
        } catch (const std::invalid_argument& error) {
            LOG_WARN << "[Collector] derived_config_invalid: device_id=" << device.id << " " << error.what();
        }
    }
    return std::make_shared<const RuntimeSnapshot>(std::move(snapshot));
}

void SnapshotStore::publish(RuntimeSnapshot snapshot) {
    const auto previous = current();
    if (previous && previous->links == snapshot.links && previous->devices == snapshot.devices && previous->realtimeDevices == snapshot.realtimeDevices) {
        return;
    }
    for (const auto& link : snapshot.links) {
        protocolDefinition(link.protocol).validateLink(link);
    }
    for (const auto& device : snapshot.devices) {
        if (device.storagePolicy != "report" && device.storagePolicy != "change") {
            throw std::invalid_argument("invalid runtime storage policy");
        }
    }
    auto next = makeRuntimeSnapshot(std::move(snapshot));
    // 新主动连接先由执行本次配置变更的 Worker 在本地认领。其他 Worker 此时
    // 仍只看得到上一版，不会抢拨；已有目标由 TCP 认领表保留原连接及退避状态。
    ApplySnapshot apply;
    if (previous) {
        std::lock_guard lock(mutex_);
        for (const auto& reader : readers_) {
            if (reader.worker.is_current()) {
                apply = reader.apply;
                break;
            }
        }
    }
    if (apply) {
        apply(next);
    }
    std::vector<Reader> readers;
    {
        std::lock_guard lock(mutex_);
        readers = readers_;
        current_ = std::move(next);
    }
    for (const auto& reader : readers) {
        if (!reader.wake.expired() && !reader.worker.is_current() && !reader.worker.defer_completion([weak = reader.wake] {
                if (const auto wake = weak.lock()) {
                    wake->notify();
                }
            })) {
            LOG_ERROR << "[Collector] configuration_wake_failed";
        }
    }
    if (previous && notify_) {
        notify_();
    }
}

std::shared_ptr<const RuntimeSnapshot> SnapshotStore::current() const {
    std::lock_guard lock(mutex_);
    return current_;
}

std::shared_ptr<const RuntimeSnapshot> SnapshotStore::subscribe(std::size_t index, ruvia::worker_ref worker, std::weak_ptr<infra::WakeLatch> wake, ApplySnapshot apply) {
    std::lock_guard lock(mutex_);
    if (!current_) {
        throw std::logic_error("collector configuration is not ready");
    }
    readers_.at(index) = { std::move(worker), std::move(wake), std::move(apply) };
    return current_;
}

void SnapshotStore::unsubscribe(std::size_t index) {
    std::lock_guard lock(mutex_);
    readers_.at(index) = {};
}

std::shared_ptr<const RealtimeDeviceDefinition> SnapshotStore::realtimeDevice(std::string_view id) const {
    auto snapshot = current();
    const auto* device = snapshot->findRealtimeDevice(id);
    return { std::move(snapshot), device };
}

} // namespace service::collector
