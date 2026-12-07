#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <deque>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/channel.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task_scope.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/http.h"
#include "service/common/message_rpc.h"
#include "service/common/redis_scope.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/utils/log.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"
#include "service/utils/worker_task.h"

namespace service::utils {

inline constexpr std::string_view kCancelRpcScript = R"lua(
redis.call('SET', KEYS[1], '1', 'EX', ARGV[1])
return redis.call('PUBLISH', KEYS[2], ARGV[2])
)lua";

inline constexpr std::string_view kEnqueueRpcScript = R"lua(
local id = redis.call('XADD', KEYS[1], '*', unpack(ARGV))
redis.call('PUBLISH', KEYS[2], id)
return id
)lua";

namespace rpc_detail {

inline std::string decodeReply(std::string_view reply) {
    if (reply.starts_with("OK\n")) {
        return std::string(reply.substr(3));
    }
    if (reply.starts_with("ERR\n")) {
        reply.remove_prefix(4);
        const auto statusEnd = reply.find('\n');
        if (statusEnd != std::string_view::npos) {
            const auto status = service::utils::parseInt64(reply.substr(0, statusEnd));
            reply.remove_prefix(statusEnd + 1);
            const auto codeEnd = reply.find('\n');
            if (status && *status >= 400 && *status <= 599 && codeEnd != std::string_view::npos) {
                throw ruvia::http_error(ruvia::http_error_info_options{ .status_ = ruvia::http_status_code::try_from_value(*status).value(), .code_ = reply.substr(0, codeEnd), .message_ = reply.substr(codeEnd + 1) });
            }
        }
    }
    service::common::fail(service::common::kBadGatewayErrorCode, "Invalid background operation response", 502);
}

inline ruvia::task<void> expireAtDeadline(const ruvia::worker_ref& worker, std::chrono::steady_clock::time_point deadline, ruvia::stop_source& expired, ruvia::stop_token stop) {
    const auto remaining = deadline - std::chrono::steady_clock::now();
    const auto delay = remaining > std::chrono::steady_clock::duration::zero()
        ? std::chrono::duration_cast<std::chrono::milliseconds>(remaining)
        : std::chrono::milliseconds(0);
    (void)co_await ruvia::sleep_for(worker, delay, stop);
    if (!stop.stop_requested()) {
        expired.request_stop();
    }
}

template <typename Context>
ruvia::task<std::optional<std::string>> waitForReplyDirect(Context& context, const ruvia::worker_ref& worker, const std::string& requestStream, const std::string& id, const std::string& replyKey, const std::string& replyChannel, std::string_view component, std::string_view operation, std::string payload, std::int64_t deadline, ruvia::stop_token stop) {
    using ruvia::redis;
    const auto storage = redis(context).with_options({ .stop_token_ = stop });
    bool enqueued = false;
    while (!stop.stop_requested()) {
        bool sendingRequest = false;
        try {
            auto notifications = storage.subscription();
            const std::string_view channels[]{ replyChannel };
            co_await notifications.subscribe(channels);
            bool confirmed = false;
            while (const auto event = co_await notifications.read()) {
                if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed && confirmation->name() == replyChannel) {
                    confirmed = true;
                    break;
                }
            }
            if (!confirmed) {
                if (stop.stop_requested()) {
                    break;
                }
                throw ruvia::redis_error(ruvia::backend_error_code::io_error, "RPC reply subscription closed before confirmation");
            }
            if (!enqueued) {
                const auto requestArguments = service::message::rpc::Contract::requestArguments(requestStream, id, component, operation, std::move(payload), deadline);
                const auto inputChannel = service::message::consumer::inputChannel(context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestStream);
                const std::string_view keys[]{ requestStream, inputChannel };
                const std::vector<std::string_view> arguments(requestArguments.begin() + 3, requestArguments.end());
                // An uncertain append is never repeated. Its persisted deadline
                // and cancellation fence bound execution even if its reply is lost.
                sendingRequest = true;
                const auto result = co_await storage.eval(kEnqueueRpcScript, keys, arguments);
                if (result.kind() != ruvia::redis_value::kind_type::string) {
                    service::utils::redis::throwValue("RPC enqueue", result);
                }
                enqueued = true;
                sendingRequest = false;
            }
            while (!stop.stop_requested()) {
                // Confirm before this read: it closes both the initial request
                // race and the lost-notification window on subscription recovery.
                if (const auto result = co_await storage.get(replyKey)) {
                    co_return std::string(*result);
                }
                const auto event = co_await notifications.read();
                if (!event) {
                    break;
                }
                if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::unsubscribed) {
                    break;
                }
            }
        } catch (const ruvia::redis_error& error) {
            if (stop.stop_requested()) {
                break;
            }
            if (sendingRequest ||
                (error.code() != ruvia::backend_error_code::io_error &&
                 error.code() != ruvia::backend_error_code::connect_failed &&
                 error.code() != ruvia::backend_error_code::timeout)) {
                throw;
            }
            LOG_WARN << "RPC " << component << '.' << operation << " subscription reconnecting: " << error.what();
        }
        if (!stop.stop_requested()) {
            (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(100), stop);
        }
    }
    co_return std::nullopt;
}

} // namespace rpc_detail

// Multiplexes all active RPC reply channels on one Service Worker over a single
// Redis Pub/Sub connection while closing immediately when idle.
class RpcReplyMultiplexer final {
  public:
    struct Waiter final {
        std::string channel;
        bool subscribeSent{ false };
        bool confirmed{ false };
        bool removed{ false };
        std::pair<ruvia::channel_sender<int>, ruvia::channel_receiver<int>> wake;
    };

    void start(ruvia::web_worker_ref worker) {
        stop_ = std::make_unique<ruvia::stop_source>();
        try {
            service::utils::startWorkerTask(worker, stop_->token(), stopped_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
                return run(context, ready, stop);
            });
        } catch (...) {
            this->stop();
            throw;
        }
    }

    void stop() {
        if (!stop_) {
            return;
        }
        stop_->request_stop();
        if (idleWake_) {
            (void)idleWake_->first.send(1);
        }
        if (commandWake_) {
            (void)commandWake_->first.send(1);
        }
        for (const auto& [_, waiter] : waiters_) {
            (void)waiter->wake.first.send(1);
        }
        service::utils::joinWorkerTask(stopped_);
        stop_.reset();
    }

    ~RpcReplyMultiplexer() { stop(); }

    std::shared_ptr<Waiter> acquire(const ruvia::worker_ref& worker, std::string channel) {
        auto waiter = std::make_shared<Waiter>(Waiter{
            .channel = channel,
            .wake = ruvia::make_channel<int>(worker, { .capacity_ = 1 }),
        });
        waiters_.insert_or_assign(std::move(channel), waiter);
        if (idleWake_) {
            (void)idleWake_->first.send(1);
        }
        if (commandWake_) {
            (void)commandWake_->first.send(1);
        }
        return waiter;
    }

    void release(const std::string& channel, const std::shared_ptr<Waiter>& waiter) {
        waiter->removed = true;
        const auto found = waiters_.find(channel);
        if (found != waiters_.end() && found->second == waiter) {
            waiters_.erase(found);
        }
        if (waiter->subscribeSent && !waiters_.empty()) {
            pendingUnsubscribes_.push_back(channel);
        }
        if (commandWake_) {
            (void)commandWake_->first.send(1);
        }
    }

  private:
    ruvia::task<void> run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        idleWake_.emplace(ruvia::make_channel<int>(context.worker(), { .capacity_ = 1 }));
        ready.set_value();
        while (!stop.stop_requested()) {
            if (waiters_.empty()) {
                pendingUnsubscribes_.clear();
                (void)co_await idleWake_->second.receive({ .stop_token_ = stop });
                continue;
            }
            pendingUnsubscribes_.clear();
            for (const auto& [_, waiter] : waiters_) {
                waiter->subscribeSent = false;
                waiter->confirmed = false;
            }
            bool disconnected = false;
            try {
                ruvia::stop_source sessionStop;
                const ruvia::stop_group subStop({ stop, sessionStop.token() });
                auto subscription = ruvia::redis(context).with_options({ .stop_token_ = subStop.token() }).subscription();
                // Ruvia rejects read() before the first subscribe, so open the
                // session with the current channels before reading starts.
                if (!co_await subscribePending(subscription)) {
                    continue;
                }
                ruvia::task_scope sessionScope(context.worker());
                commandWake_.emplace(ruvia::make_channel<int>(context.worker(), { .capacity_ = 1 }));
                sessionScope.spawn(endSessionOnFailure(readSession(subscription, sessionStop, subStop.token()), sessionStop));
                sessionScope.spawn(endSessionOnFailure(driveCommands(subscription, sessionStop, subStop.token()), sessionStop));
                co_await sessionScope.join();
            } catch (const std::exception& error) {
                if (!stop.stop_requested()) {
                    LOG_WARN << "RPC reply multiplexer reconnecting: " << error.what();
                    disconnected = true;
                }
            }
            commandWake_.reset();
            for (const auto& [_, waiter] : waiters_) {
                waiter->subscribeSent = false;
                waiter->confirmed = false;
                (void)waiter->wake.first.send(1);
            }
            if (!waiters_.empty() && !stop.stop_requested() && disconnected) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(100), stop);
            }
        }
        idleWake_.reset();
    }

    // The session tasks wait on the session token, not the scope's, so a
    // failure in one must end the other before the scope can join.
    static ruvia::task<void> endSessionOnFailure(ruvia::task<void> work, ruvia::stop_source& sessionStop) {
        try {
            co_await std::move(work);
        } catch (...) {
            sessionStop.request_stop();
            throw;
        }
    }

    ruvia::task<void> readSession(ruvia::redis_subscription& subscription, ruvia::stop_source& sessionStop, ruvia::stop_token stop) {
        while (!stop.stop_requested()) {
            const auto event = co_await subscription.read();
            if (!event) {
                if (stop.stop_requested() || waiters_.empty()) {
                    sessionStop.request_stop();
                    co_return;
                }
                throw ruvia::redis_error(ruvia::backend_error_code::io_error, "RPC multiplexer subscription closed");
            }
            if (const auto* confirmation = event->confirmation()) {
                const auto name = confirmation->name();
                if (!name.has_value()) {
                    continue;
                }
                if (confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed) {
                    if (const auto found = waiters_.find(std::string(*name)); found != waiters_.end()) {
                        found->second->confirmed = true;
                        (void)found->second->wake.first.send(1);
                    }
                } else if (confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::unsubscribed) {
                    if (const auto found = waiters_.find(std::string(*name)); found != waiters_.end() && !found->second->removed) {
                        sessionStop.request_stop();
                        throw ruvia::redis_error(ruvia::backend_error_code::io_error, "RPC multiplexer subscription unexpectedly removed");
                    }
                }
            } else if (const auto* message = event->message()) {
                if (const auto found = waiters_.find(std::string(message->channel())); found != waiters_.end()) {
                    (void)found->second->wake.first.send(1);
                }
            }
        }
    }

    ruvia::task<void> driveCommands(ruvia::redis_subscription& subscription, ruvia::stop_source& sessionStop, ruvia::stop_token stop) {
        while (!stop.stop_requested()) {
            if (waiters_.empty()) {
                sessionStop.request_stop();
                co_return;
            }
            if (!pendingUnsubscribes_.empty()) {
                auto unsub = std::exchange(pendingUnsubscribes_, {});
                std::vector<std::string_view> views;
                views.reserve(unsub.size());
                for (const auto& name : unsub) {
                    views.push_back(name);
                }
                co_await subscription.unsubscribe(views);
                continue;
            }
            if (co_await subscribePending(subscription)) {
                continue;
            }
            (void)co_await commandWake_->second.receive({ .stop_token_ = stop });
        }
    }

    // Subscribes every waiter not yet sent on this session; false when none was.
    ruvia::task<bool> subscribePending(ruvia::redis_subscription& subscription) {
        std::vector<std::shared_ptr<Waiter>> toSubscribe;
        for (const auto& [_, waiter] : waiters_) {
            if (!waiter->subscribeSent && !waiter->removed) {
                waiter->subscribeSent = true;
                toSubscribe.push_back(waiter);
            }
        }
        if (toSubscribe.empty()) {
            co_return false;
        }
        std::vector<std::string_view> views;
        views.reserve(toSubscribe.size());
        for (const auto& waiter : toSubscribe) {
            views.push_back(waiter->channel);
        }
        co_await subscription.subscribe(views);
        co_return true;
    }

    std::map<std::string, std::shared_ptr<Waiter>, std::less<>> waiters_;
    std::vector<std::string> pendingUnsubscribes_;
    std::optional<std::pair<ruvia::channel_sender<int>, ruvia::channel_receiver<int>>> idleWake_;
    std::optional<std::pair<ruvia::channel_sender<int>, ruvia::channel_receiver<int>>> commandWake_;
    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
};

namespace rpc_detail {

template <typename Context>
ruvia::task<std::optional<std::string>> waitForReply(Context& context, const ruvia::worker_ref& worker, const std::string& requestStream, const std::string& id, const std::string& replyKey, const std::string& replyChannel, std::string_view component, std::string_view operation, std::string payload, std::int64_t deadline, ruvia::stop_token stop) {
    const auto& mux = context.template worker_state<std::shared_ptr<RpcReplyMultiplexer>>();
    if (!mux) {
        co_return co_await waitForReplyDirect(context, worker, requestStream, id, replyKey, replyChannel, component, operation, std::move(payload), deadline, stop);
    }
    using ruvia::redis;
    const auto storage = redis(context).with_options({ .stop_token_ = stop });
    const auto waiter = mux->acquire(worker, replyChannel);
    std::optional<std::string> reply;
    std::exception_ptr failure;
    bool enqueued = false;
    try {
        while (!stop.stop_requested()) {
            while (!stop.stop_requested() && !waiter->confirmed) {
                const auto woke = co_await waiter->wake.second.receive({ .stop_token_ = stop });
                if (!woke.has_value() && stop.stop_requested()) {
                    break;
                }
            }
            if (stop.stop_requested()) {
                break;
            }
            if (!enqueued) {
                const auto requestArguments = service::message::rpc::Contract::requestArguments(requestStream, id, component, operation, std::move(payload), deadline);
                const auto inputChannel = service::message::consumer::inputChannel(context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, requestStream);
                const std::string_view keys[]{ requestStream, inputChannel };
                const std::vector<std::string_view> arguments(requestArguments.begin() + 3, requestArguments.end());
                const auto result = co_await storage.eval(kEnqueueRpcScript, keys, arguments);
                if (result.kind() != ruvia::redis_value::kind_type::string) {
                    service::utils::redis::throwValue("RPC enqueue", result);
                }
                enqueued = true;
            }
            while (!stop.stop_requested() && waiter->confirmed) {
                if (const auto persisted = co_await storage.get(replyKey)) {
                    reply = std::string(*persisted);
                    break;
                }
                (void)co_await waiter->wake.second.receive({ .stop_token_ = stop });
            }
            if (reply) {
                break;
            }
        }
    } catch (...) {
        failure = std::current_exception();
    }
    mux->release(replyChannel, waiter);
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_return reply;
}

} // namespace rpc_detail

// A stateless call: all subscription, deadline and response resources belong to
// the accepting request. Durable replies remain authoritative, Pub/Sub is wakeup only.
template <typename Context>
ruvia::task<std::string> callRpc(Context& context, std::string_view component, std::string_view operation, std::string payload) {
    using ruvia::redis;
    using Contract = service::message::rpc::Contract;
    if (payload.size() > Contract::maximumPayload) {
        service::common::fail(service::common::kPayloadTooLargeErrorCode, "RPC payload exceeds limit", 413);
    }
    const auto& identity = context.template worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto id = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
    const auto replyKey = Contract::reply(id);
    const auto replyChannel = Contract::replyChannel(identity.channels, id);
    const auto requestStream = Contract::requests(identity.instanceId, identity.index);
    const auto cancelChannel = Contract::cancellationChannel(identity.channels, identity.instanceId, identity.index);
    const auto deadline = Contract::now() + std::chrono::duration_cast<std::chrono::milliseconds>(Contract::timeout).count();
    const auto monotonicDeadline = std::chrono::steady_clock::now() + Contract::timeout;
    // Keep the public capability address-stable until the deadline task is joined.
    const auto& worker = context.worker();
    ruvia::stop_source expired;
    ruvia::task_scope timer(worker);
    const ruvia::stop_group stop({ context.stop_token(), expired.token() });
    const ruvia::stop_group timerStop({ context.stop_token(), timer.token() });
    timer.spawn(rpc_detail::expireAtDeadline(worker, monotonicDeadline, expired, timerStop.token()));
    std::optional<std::string> response;
    std::exception_ptr failure;
    try {
        response = co_await rpc_detail::waitForReply(context, worker, requestStream, id, replyKey, replyChannel, component, operation, std::move(payload), deadline, stop.token());
    } catch (...) {
        failure = std::current_exception();
    }
    timer.request_stop();
    co_await timer.join();
    if (!response && !context.stop_token().stop_requested() && expired.token().stop_requested()) {
        // A result may have committed at the deadline while read() was stopped.
        try {
            if (const auto result = co_await redis(context).get(replyKey)) {
                response = std::string(*result);
            }
        } catch (const std::exception& error) {
            spdlog::warn("RPC {}.{} final persisted reply read failed: {}", component, operation, error.what());
        }
    }
    if (response) {
        co_return rpc_detail::decodeReply(*response);
    }
    try {
        const auto cancelledKey = Contract::cancelled(id);
        const std::string_view keys[]{ cancelledKey, cancelChannel };
        const std::string_view args[]{ Contract::replyLifetime, id };
        const auto cancelled = co_await redis(context).eval(kCancelRpcScript, keys, args);
        if (cancelled.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("RPC cancellation", cancelled);
        }
    } catch (const std::exception& error) {
        spdlog::warn("RPC {}.{} cancellation was not recorded: {}", component, operation, error.what());
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
    if (context.stop_token().stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "Background operation cancelled", 503);
    }
    service::common::fail(service::common::kGatewayTimeoutErrorCode, "Background operation timed out", 504);
}

} // namespace service::utils
