#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <string_view>

#include "service/features/collector/connection/connection_registry.h"
#include "service/features/collector/connection/device_bindings.types.h"

namespace service::collector {

// 只读查询必须同时匹配报文代次和当前协议代次。EOF 之后仍可排空已入队的报文。
class RouteIndex final {
  public:
    explicit RouteIndex(const ConnectionRegistry& connections) : connections_(connections) {}

    [[nodiscard]] const DeviceBindings* bindings(std::string_view connectionId, std::uint64_t sessionEpoch) const noexcept {
        if (connections_.session(connectionId) != sessionEpoch) {
            return nullptr;
        }
        const auto connection = routes_.find(connectionId);
        if (connection == routes_.end()) {
            return nullptr;
        }
        const auto session = connection->second.find(sessionEpoch);
        return session == connection->second.end() ? nullptr : &session->second;
    }

    [[nodiscard]] std::string deviceCodes(std::string_view connectionId, std::uint64_t sessionEpoch) const {
        const auto* devices = bindings(connectionId, sessionEpoch);
        return devices ? devices->deviceCodes() : std::string{};
    }

  private:
    friend class RouteRegistry;

    const ConnectionRegistry& connections_;
    std::map<std::string, std::map<std::uint64_t, DeviceBindings>, std::less<>> routes_;
};

} // namespace service::collector
