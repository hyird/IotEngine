#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/redis_scope.h"
#include "service/features/open_access/access.entity.h"
#include "service/features/open_access/access.types.h"

namespace service::access::delivery {

inline constexpr std::int64_t kDeliveryProgressTtlSeconds = 7 * 24 * 60 * 60;

// 一个队首一份计划。候选和筛选出的目标都借用本批的授权目录，直到所有投递完成。
struct InitialDelivery final {
    Delivery delivery;
    std::span<const std::shared_ptr<const Target>> candidates;
    std::vector<const Target*> targets;
    std::exception_ptr error;
};

ruvia::task<void> initialTargets(ruvia::web_worker_context& context, std::span<InitialDelivery> events);

class DeliveryResults final {
  public:
    explicit DeliveryResults(const message::RedisChannelScope& scope);

    ruvia::task<void> enqueue(
        ruvia::web_worker_context& context,
        const Target& target,
        const Delivery& delivery,
        const DeliveryResponse& response,
        std::string_view claimToken,
        std::int64_t previousAttempts
    ) const;

  private:
    std::string stream_;
    std::string inputChannel_;
    std::string retryChannel_;
};

// 首次失败起保留期与投递进度一致；重排只改变分数，不延长原始 TTL。
inline constexpr std::chrono::milliseconds kRetryInitialDelay{ 1000 };
inline constexpr std::chrono::milliseconds kRetryMaximumDelay = std::chrono::minutes(30);
// 认领租约覆盖最长 30 秒的投递超时；认领者失联后条目到期，由其他 Worker 接手。
inline constexpr std::chrono::milliseconds kRetryClaimLease = std::chrono::minutes(2);
// 一次认领的条目并发投递，与单事件目标并发上限一致。
inline constexpr std::size_t kTargetConcurrency = 4;

// 第 attempts 次失败后的等待：1 秒起逐次翻倍，封顶 30 分钟。
std::chrono::milliseconds retryDelay(std::int64_t attempts);

struct RetryClaim final {
    std::vector<DeliveryRetryRecord> records;
    std::string token;
    std::optional<std::chrono::milliseconds> wait;
};

ruvia::task<RetryClaim> claimRetries(ruvia::web_worker_context& context);

struct RetryTarget final {
    const Target* target{};
    std::exception_ptr error;
};

ruvia::task<void> prepareRetries(ruvia::web_worker_context& context, const RetryClaim& claim, std::span<RetryTarget> targets);

} // namespace service::access::delivery
