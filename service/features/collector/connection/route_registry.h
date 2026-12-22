#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/connection/route_index.h"

namespace service::collector {

// 每个路由只登记一次 (连接、设备、代次)，包含等候 Redis 确认或需在停机时重试清理的身份。
class RouteRegistry final {
  public:
    using Close = std::function<void(std::string_view, std::string)>;
    RouteRegistry(ruvia::redis_executor redis, common::UuidV7State& uuidState, const common::WorkerIdentity& identity, const std::string& workerInstanceId, const ConnectionRegistry& connections, Close close);
    RouteRegistry(const RouteRegistry&) = delete;
    RouteRegistry& operator=(const RouteRegistry&) = delete;

    [[nodiscard]] const RouteIndex& index() const noexcept { return index_; }

    ruvia::task<bool> bind(const ProtocolAction& action, std::uint64_t sessionEpoch);
    ruvia::task<void> renew();
    ruvia::task<void> refresh(const ProtocolSessionRefresh& refresh);
    ruvia::task<void> disconnect(std::string_view connectionId, std::uint64_t sessionEpoch, std::string_view reason);

    void stop() noexcept { stopping_ = true; }

    ruvia::task<void> releaseAll();

  private:
    ruvia::task<void> registerDevice(const ProtocolAction& action, std::uint64_t epoch, std::string linkId);
    ruvia::task<void> offline(std::string_view deviceId, std::string_view connectionId, std::uint64_t epoch, std::string_view reason);
    [[nodiscard]] bool confirm(std::string_view connectionId, DeviceBinding binding);
    void forget(std::string_view connectionId, std::string_view deviceId, std::uint64_t epoch);

    ruvia::redis_executor redis_;
    common::UuidV7State& uuidState_;
    const common::WorkerIdentity& identity_;
    const std::string& workerInstanceId_;
    const ConnectionRegistry& connections_;
    Close close_;
    RouteIndex index_;
    bool stopping_ = false;
};

} // namespace service::collector
