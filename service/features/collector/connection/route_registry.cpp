#include "service/features/collector/connection/route_registry.h"

#include <iterator>
#include <set>

#include "service/features/collector/state/state.processor.h"

namespace service::collector {

RouteRegistry::RouteRegistry(Directory& directory, const common::WorkerIdentity& identity, const ConnectionRegistry& connections)
    : directory_(directory), workerIndex_(identity.index), index_(connections) {}

bool RouteRegistry::current(std::string_view deviceId, std::string_view connectionId, std::uint64_t epoch) const {
    return !stopping_ && index_.connections_.live(connectionId, epoch) &&
        directory_.owns(deviceId, workerIndex_, connectionId, epoch);
}

bool RouteRegistry::bind(const ProtocolAction& action, std::uint64_t epoch) {
    const auto active = [&] {
        return !stopping_ && index_.connections_.live(action.connectionId, epoch);
    };
    if (!active() || !directory_.bind(action.deviceId, workerIndex_, action.connectionId, epoch)) {
        return false;
    }
    // 踢掉同 Worker 的旧连接会同步执行断线回调，新连接也可能已被关闭。
    if (!active()) {
        directory_.offline(action.deviceId, workerIndex_, action.connectionId, epoch);
        return false;
    }
    auto& sessions = index_.routes_[action.connectionId];
    sessions[epoch].codesByDeviceId_.insert_or_assign(action.deviceId, action.deviceCode);
    for (auto it = sessions.begin(); it->first < epoch;) {
        auto& devices = it->second.codesByDeviceId_;
        devices.erase(action.deviceId);
        it = devices.empty() ? sessions.erase(it) : std::next(it);
    }
    return true;
}

void RouteRegistry::refresh(const ProtocolSessionRefresh& refresh) {
    const auto bound = index_.routes_.find(refresh.connectionId);
    if (bound == index_.routes_.end()) {
        return;
    }
    std::set<std::string_view> retained;
    for (const auto& action : refresh.startedActions) {
        if (action.kind == ProtocolActionKind::BindDevice) {
            retained.insert(action.deviceId);
        }
    }
    // 新绑定完成前保留旧代次的清理身份；迟到的刷新不能撤下已登记的新代次。
    auto& sessions = bound->second;
    for (auto it = sessions.begin(); it != sessions.end() && it->first < refresh.sessionEpoch;) {
        auto& devices = it->second.codesByDeviceId_;
        std::erase_if(devices, [&](const auto& item) {
            if (retained.contains(item.first)) {
                return false;
            }
            directory_.offline(item.first, workerIndex_, refresh.connectionId, it->first);
            return true;
        });
        it = devices.empty() ? sessions.erase(it) : std::next(it);
    }
    if (sessions.empty()) {
        index_.routes_.erase(bound);
    }
}

void RouteRegistry::offline(std::string_view connectionId, std::uint64_t epoch) {
    const auto bound = index_.routes_.find(connectionId);
    if (bound == index_.routes_.end()) {
        return;
    }
    for (auto& [generation, bindings] : bound->second) {
        if (generation > epoch) {
            break;
        }
        if (bindings.offline_) {
            continue;
        }
        for (const auto& [deviceId, code] : bindings.codesByDeviceId_) {
            directory_.offline(deviceId, workerIndex_, connectionId, generation);
        }
        bindings.offline_ = true;
    }
    if (bound->second.rbegin()->first <= epoch) {
        directory_.closed(workerIndex_, connectionId);
    }
}

void RouteRegistry::disconnect(std::string_view connectionId, std::uint64_t epoch) {
    const auto bound = index_.routes_.find(connectionId);
    if (bound == index_.routes_.end()) {
        return;
    }
    offline(connectionId, epoch);
    auto& sessions = bound->second;
    sessions.erase(sessions.begin(), sessions.upper_bound(epoch));
    if (sessions.empty()) {
        index_.routes_.erase(bound);
    }
}

} // namespace service::collector
