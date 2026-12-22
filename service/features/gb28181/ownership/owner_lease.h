#pragma once

#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/messaging/redis_scope.h"
#include "service/features/gb28181/gb28181.types.h"

namespace service::gb28181 {

class OwnerLeaseStore final {
  public:
    // Preview sessions have no durable aggregate and use an empty deadline member.
    [[nodiscard]] static ruvia::task<bool> claim(const ruvia::redis_executor& connection, const service::message::RedisChannelScope& scope, std::string_view key, std::string_view token, std::string_view previousToken, std::string_view deadlineMember);

    [[nodiscard]] static ruvia::task<bool> renew(const ruvia::redis_executor& connection, std::string_view key, std::string_view token, std::string_view deadlineMember);

    // Only remove a deadline after the offline projection is durable.
    [[nodiscard]] static ruvia::task<void> release(const ruvia::redis_executor& connection, std::string_view key, std::string_view token, std::string_view settledMember);

    [[nodiscard]] static ruvia::task<DueOwnerClaim> claimDue(const ruvia::redis_executor& redis);

    [[nodiscard]] static ruvia::task<void> complete(const ruvia::redis_executor& redis, const DueOwner& owner);
};

} // namespace service::gb28181
