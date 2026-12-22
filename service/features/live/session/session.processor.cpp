#include "service/features/live/session/session.processor.h"

#include <chrono>
#include <exception>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>

#include "service/common/live/live.message.h"
#include "service/common/worker/identity.h"
#include "service/features/live/session/session.entity.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/completion.h"

namespace service::live::session {
namespace {

const std::string kTtlText = std::to_string(persistence::kTtl.count());

ruvia::task<void> initialize(ruvia::context& context, service::common::LiveSessionRef session, ruvia::stop_token stop) {
    const auto key = service::message::live::sessionKey(session.id);
    const std::string_view keys[]{ key };
    const std::string_view args[]{ session.userId, session.endpoint, kTtlText };
    static const ruvia::redis_script script{ persistence::kInitializeScript };
    const auto reply = co_await ruvia::redis(context).with_options({ .stop_token_ = std::move(stop) }).eval_script(script, keys, args);
    if (!reply.is_integer() || reply.integer() != 1) {
        service::infra::redis::throwReplyError("initialize live session", reply);
    }
}

ruvia::task<bool> publishScope(ruvia::context& context, service::common::LiveSessionRef session, std::string scopeJson) {
    const auto& scope = context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
    const auto key = service::message::live::sessionKey(session.id);
    const auto channel = service::message::live::sessionChannel(scope, session.id);
    const std::string_view keys[]{ key, channel };
    const std::string_view args[]{ session.userId, session.endpoint, scopeJson, kTtlText };
    static const ruvia::redis_script script{ persistence::kPublishScopeScript };
    const auto reply = co_await ruvia::redis(context).eval_script(script, keys, args);
    if (!reply.is_integer()) {
        service::infra::redis::throwReplyError("publish live scope", reply);
    }
    co_return reply.integer() >= 1;
}

ruvia::task<std::optional<std::string>> loadScope(ruvia::context& context, std::string_view sessionId, ruvia::stop_token stop) {
    return ruvia::redis(context).with_options({ .stop_token_ = std::move(stop) }).hget(service::message::live::sessionKey(sessionId), persistence::kScopeField);
}

ruvia::task<bool> renew(ruvia::context& context, std::string_view sessionId, ruvia::stop_token stop) {
    return ruvia::redis(context).with_options({ .stop_token_ = std::move(stop) }).expire(service::message::live::sessionKey(sessionId), persistence::kTtl);
}

ruvia::task<void> close(ruvia::context& context, std::string_view sessionId) {
    // The request executor retains its cancelled HTTP token. The same Worker's
    // independent job owns the key even if the bounded wait finishes first.
    auto [complete, done] = service::infra::makeWorkerCompletion<void>(context.worker());
    const auto posted = context.worker_state<ruvia::web_worker_ref>().post(
        [complete = std::move(complete), key = service::message::live::sessionKey(sessionId)](ruvia::web_worker_context& worker) mutable -> ruvia::task<void> {
            try {
                (void)co_await ruvia::redis(worker).with_options({ .timeout_ = std::chrono::seconds(1) }).del(key);
            } catch (const std::exception& error) {
                LOG_WARN << "Live session deletion failed; awaiting expiry: " << error.what();
            }
            (void)complete.complete();
        }
    );
    if (!posted.accepted()) {
        LOG_WARN << "Worker rejected live session deletion; awaiting expiry";
        co_return;
    }
    const auto result = co_await done.wait({ .timeout_ = std::chrono::seconds(2) });
    if (!result.has_value()) {
        LOG_WARN << "Live session deletion did not complete before disconnect";
    }
}

} // namespace

service::common::LiveSessionPort port() noexcept {
    return {
        .initialize = &initialize,
        .loadScope = &loadScope,
        .renew = &renew,
        .close = &close,
        .publishScope = &publishScope,
    };
}

} // namespace service::live::session
