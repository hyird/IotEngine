#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/open_access/access.entity.h"
#include "service/features/open_access/access.types.h"

namespace service::access::delivery {

inline constexpr std::int64_t kDeliveryProgressTtlSeconds = 7 * 24 * 60 * 60;

ruvia::task<std::vector<const Target*>> initialTargets(ruvia::web_worker_context& context, const Delivery& delivery, std::span<const std::shared_ptr<const Target>> candidates);

ruvia::task<void> enqueueResult(
    ruvia::web_worker_context& context,
    const Target& target,
    const Delivery& delivery,
    const DeliveryResponse& response,
    std::string_view claimToken,
    std::int64_t previousAttempts
);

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

ruvia::task<bool> prepareRetry(ruvia::web_worker_context& context, const DeliveryRetryRecord& record, std::string_view token, bool authorized);

} // namespace service::access::delivery
