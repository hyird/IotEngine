#pragma once

#include <chrono>
#include <exception>
#include <stdexcept>
#include <string>

#include <ruvia/redis_executor.h>
#include <ruvia/redis_subscription.h>
#include <ruvia/task.h>

#include "service/common/messaging/redis_scope.h"

namespace service::infra {

// The key belongs to one process incarnation. A failed participant aborts
// startup for that incarnation; a restart always has a fresh identity.
template <typename Context, typename Operation>
ruvia::task<void> initializeOncePerInstance(Context& context, const message::RedisChannelScope& channels, std::string completionKey, Operation operation) {
    const auto redis = ruvia::redis(context);
    const auto expiry = ruvia::redis_set_expiration::expires_after(std::chrono::hours(24));
    const auto claim = co_await redis.set(completionKey, "running", { .condition_ = ruvia::redis_set_condition::if_absent, .expiration_ = expiry, .previous_value_ = ruvia::redis_set_previous_value_policy::return_ });
    if (claim.previous() == "ready") {
        co_return;
    }
    const auto channel = message::wake::channel(channels, completionKey);
    if (!claim.previous()) {
        std::exception_ptr failure;
        try {
            co_await operation(context);
        } catch (...) {
            failure = std::current_exception();
        }
        (void)co_await redis.set(completionKey, failure ? "failed" : "ready", { .expiration_ = expiry });
        (void)co_await redis.publish(channel, "1");
        if (failure) {
            std::rethrow_exception(failure);
        }
        co_return;
    }

    // Preparation precedes LiveHub. Only a contending Worker borrows a
    // temporary subscription. Check the durable result *after* confirmation.
    auto subscription = redis.subscription();
    co_await subscription.subscribe(channel);
    const auto confirmed = co_await subscription.read({ .timeout_ = std::chrono::seconds(10) });
    if (!confirmed || !confirmed->confirmation() || confirmed->confirmation()->kind() != ruvia::redis_pubsub_confirmation_kind::subscribed) {
        throw std::runtime_error("startup barrier subscription failed");
    }
    auto state = co_await redis.get(completionKey);
    if (state == "running") {
        (void)co_await subscription.read({ .timeout_ = std::chrono::minutes(5) });
        state = co_await redis.get(completionKey);
    }
    if (state != "ready") {
        throw std::runtime_error("startup projection failed: " + completionKey);
    }
}

} // namespace service::infra
