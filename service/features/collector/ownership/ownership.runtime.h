#pragma once

#include <chrono>
#include <functional>
#include <map>
#include <string>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>

#include "service/common/worker/identity.h"
#include "service/features/collector/collector.types.h"
#include "service/features/collector/scheduling/scheduling.runtime.h"

namespace service::collector {

// 单个目标的本地使用权和续期/过期时间同生共灭。Redis 持有 15 秒，
// 本地从发起请求起最多使用 12 秒，不把慢响应算作新的可用时间。
class TargetLeaseManager final {
  public:
    using Revoked = std::function<void(const ClientTargetKey&, std::string_view, std::string)>;
    TargetLeaseManager(ruvia::redis_executor redis, const common::WorkerIdentity& identity, DeadlineScheduler& scheduler, ruvia::task_group& scope, Revoked revoked);
    TargetLeaseManager(const TargetLeaseManager&) = delete;
    TargetLeaseManager& operator=(const TargetLeaseManager&) = delete;

    ~TargetLeaseManager() { stop(); }

    [[nodiscard]] std::string ownerToken(const std::string& connectionId) const { return ownerPrefix_ + connectionId; }

    void request(ClientTargetKey target, std::string connectionId, std::function<void(bool)> completed);
    void release(ClientTargetKey target, std::string connectionId);
    ruvia::task<void> renew();
    void stop() noexcept;
    // 停止回调且已 join 后逐项清理 Redis 所有权。
    ruvia::task<void> releaseAll();

  private:
    using Clock = DeadlineScheduler::Clock;

    struct Lease {
        std::string connectionId;
        DeadlineScheduler::Token token = 0;
        Clock::time_point expiresAt{};
    };

    static constexpr auto kValidity = std::chrono::seconds(12);
    ruvia::task<void> claim(ClientTargetKey target, std::string connectionId, std::function<void(bool)> completed);
    ruvia::task<void> releaseRemote(ClientTargetKey target, std::string connectionId);
    void scheduleRenewal();
    void arm(const ClientTargetKey& target, Lease& lease, Clock::time_point began);
    void revoke(const ClientTargetKey& target, std::string reason);

    ruvia::redis_executor redis_;
    std::string ownerPrefix_;
    DeadlineScheduler& scheduler_;
    ruvia::task_group& scope_;
    Revoked revoked_;
    std::map<ClientTargetKey, Lease> leases_;
    DeadlineScheduler::Token renewal_ = 0;
    bool stopped_ = false;
};

} // namespace service::collector
