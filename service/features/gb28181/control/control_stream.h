#pragma once

#include <optional>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/features/gb28181/gb28181.entity.h"
#include "service/features/gb28181/gb28181.types.h"

namespace service::gb28181 {

class ControlStream final {
  public:
    [[nodiscard]] static ruvia::task<void> publish(
        const ruvia::redis_executor& redis,
        const service::message::RedisChannelScope& scope,
        const std::string& controlKey,
        const std::string& ownerKey,
        std::string_view ownerToken,
        std::span<const service::message::StreamField> fields
    );

    [[nodiscard]] static ruvia::task<ControlClaimResult> claim(
        const ruvia::redis_executor& redis,
        const std::string& ownerKey,
        const std::string& claimKey,
        const std::string& cancelKey,
        const std::string& ownerToken,
        std::string_view deadline
    );

    [[nodiscard]] static ruvia::task<bool> cancelled(
        const ruvia::redis_executor& redis,
        const std::string& cancelKey
    );

    [[nodiscard]] static ruvia::task<void> ensureGroup(const ruvia::redis_executor& redis, std::string_view stream, std::string_view group);

    [[nodiscard]] static ruvia::task<void> refresh(const ruvia::redis_executor& redis, std::string_view stream);

    [[nodiscard]] static ruvia::task<std::optional<ControlResultRecord>> result(
        const ruvia::redis_executor& redis,
        std::string_view key
    );

    [[nodiscard]] static ruvia::task<void> complete(
        const ruvia::redis_executor& redis,
        const service::message::RedisChannelScope& scope,
        std::string_view replyTopic,
        std::string_view controlStream,
        std::string_view group,
        std::string_view messageId,
        std::string_view status,
        std::string_view payload,
        std::string_view resultKey,
        std::string_view claimKey,
        std::string_view claimOwner
    );

    [[nodiscard]] static ruvia::task<void> cancel(const ruvia::redis_executor& redis, std::string_view cancelKey);
};

} // namespace service::gb28181
