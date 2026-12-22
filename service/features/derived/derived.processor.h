#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/messaging/redis_scope.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/features/derived/derived.types.h"

namespace service::derived {

struct Result {
    std::optional<std::int64_t> nextDeadline;
    bool changed{};
    bool published{};
};

class DerivedPointProcessor final {
  public:
    // 原文不是 JSON 或没有派生点时返回空；派生点定义错误抛出 std::invalid_argument。
    [[nodiscard]] static std::optional<DeviceCalculation> prepare(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources = {}, std::string_view snapshotDigest = {});

    static ruvia::task<Result> append(const ruvia::redis_executor& redis, const service::message::RedisChannelScope& scope, const DeviceCalculation& device, message::ParsedDeviceMessage& message, bool expiration = false, bool deduplicate = false);

    // Immutable journal inputs are ordered by event time and record ID by the caller.
    // Rebuild from an empty state, including deadlines between observations, so an
    // out-of-order input repairs all later affected expressions and windows.
    static std::vector<message::ParsedDeviceMessage> replayHistory(const DeviceCalculation& device, const std::vector<message::ParsedDeviceMessage>& inputs, State* persisted = nullptr, const message::ParsedDeviceMessage* preceding = nullptr);
};
} // namespace service::derived
