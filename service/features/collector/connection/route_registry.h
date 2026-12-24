#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

#include "service/common/worker/identity.h"
#include "service/features/collector/connection/route_index.h"

namespace service::collector {

class Directory;

class RouteRegistry final {
  public:
    RouteRegistry(Directory& directory, const common::WorkerIdentity& identity, const ConnectionRegistry& connections);
    RouteRegistry(const RouteRegistry&) = delete;
    RouteRegistry& operator=(const RouteRegistry&) = delete;

    [[nodiscard]] const RouteIndex& index() const noexcept { return index_; }

    [[nodiscard]] bool current(std::string_view deviceId, std::string_view connectionId, std::uint64_t sessionEpoch) const;
    bool bind(const ProtocolAction& action, std::uint64_t sessionEpoch);
    void refresh(const ProtocolSessionRefresh& refresh);
    // EOF 立即撤下命令路由；排空已入队报文后再释放协议匹配信息。
    void offline(std::string_view connectionId, std::uint64_t sessionEpoch);
    void disconnect(std::string_view connectionId, std::uint64_t sessionEpoch);

    void stop() noexcept { stopping_ = true; }

  private:
    Directory& directory_;
    std::size_t workerIndex_;
    RouteIndex index_;
    bool stopping_ = false;
};

} // namespace service::collector
