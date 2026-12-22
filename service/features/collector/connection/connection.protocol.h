#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>

#include "service/features/collector/engine/engine.types.h"

namespace service::collector {

// EOF 立即摘除 socket，但此前入队的数据仍属于正在排空的协议代次。
class ConnectionRegistry final {
  public:
    void opened(const ProtocolConnectionInfo& info);
    std::optional<ProtocolConnectionInfo> closed(std::string_view connectionId);
    [[nodiscard]] const ProtocolConnectionInfo* network(std::string_view connectionId) const noexcept;
    [[nodiscard]] std::string remoteAddress(std::string_view connectionId) const;
    [[nodiscard]] bool live(std::string_view connectionId, std::uint64_t epoch) const noexcept;
    [[nodiscard]] std::optional<std::uint64_t> session(std::string_view connectionId) const noexcept;
    [[nodiscard]] bool activate(const ProtocolConnectionInfo& info);
    void advance(const std::string& connectionId, std::uint64_t epoch);
    void retire(std::string_view connectionId, std::uint64_t epoch);

  private:
    struct Connection {
        std::optional<ProtocolConnectionInfo> network;
        std::optional<std::uint64_t> session;
    };

    std::map<std::string, Connection, std::less<>> connections_;
};

using RouteTable = std::map<std::string, DeviceRoutes, std::less<>>;

} // namespace service::collector
