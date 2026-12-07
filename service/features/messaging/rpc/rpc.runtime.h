#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <ruvia/channel.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task_scope.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/http.h"
#include "service/common/message_envelope.h"
#include "service/common/message_rpc.h"
#include "service/common/worker.h"
#include "service/features/messaging/rpc/rpc.service.h"
#include "service/utils/log.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/worker_task.h"

namespace service::messaging::rpc {

// Durable requests belong to the accepting Service Worker. The cancellation
// channel is only a wakeup: its persisted keys are checked on initial execution
// and after a lost subscription. Completed results likewise remain persisted.
class RpcConsumerRuntime final {
  public:
    using Handler = std::function<ruvia::task<std::string>(ruvia::web_worker_context&, std::string_view, std::string_view, ruvia::stop_token)>;

    void add(std::string component, Handler handler) {
        if (stop_ || !handlers_.emplace(std::move(component), std::move(handler)).second) {
            throw std::logic_error("Invalid RPC handler registration");
        }
    }

    void start(ruvia::web_worker_ref worker) {
        stop_ = std::make_unique<ruvia::stop_source>();
        try {
            service::utils::startWorkerTask(worker, stop_->token(), cancellationsStopped_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
                return cancellations(context, ready, stop);
            });
            service::utils::startWorkerTask(worker, stop_->token(), monitorStopped_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
                return monitor(context, ready, stop);
            });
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
        service::utils::joinWorkerTask(stopped_);
        service::utils::joinWorkerTask(cancellationsStopped_);
        service::utils::joinWorkerTask(monitorStopped_);
        stop_.reset();
    }

    ~RpcConsumerRuntime() { stop(); }

  private:
    struct Pending {
        ruvia::stop_source stop;
        std::int64_t deadline = 0;
        std::chrono::steady_clock::time_point monotonicDeadline{};
        std::string requestId;
    };

    struct Wake {
        ruvia::channel_sender<int> sender;
        ruvia::channel_receiver<int> receiver;
    };

    ruvia::task<void> process(
        ruvia::web_worker_context& context,
        service::message::StreamMessage message,
        std::shared_ptr<Pending> pending,
        ruvia::stop_token stop,
        const ruvia::channel_sender<int>& available
    ) {
        const auto id = std::string(message.get("id"));
        std::string result;
        try {
            if (!ruvia::uuid::try_parse(id) || message.get("version") != service::message::rpc::Contract::version ||
                message.get("payload").size() > service::message::rpc::Contract::maximumPayload) {
                service::common::fail(10002, "Invalid background request", 400);
            }
            if (std::chrono::steady_clock::now() >= pending->monotonicDeadline) {
                service::common::fail(service::common::kGatewayTimeoutErrorCode, "Background operation timed out", 504);
            }
            const auto previous = co_await RpcReceiptService::beginRequest(ruvia::redis(context), id);
            if (previous) {
                result = previous->payload;
            } else {
                const auto handler = handlers_.find(std::string(message.get("component")));
                if (handler == handlers_.end()) {
                    service::common::fail(service::common::kServiceUnavailableErrorCode, "Background component is unavailable", 503);
                }
                const ruvia::stop_group handlerStop{ stop, pending->stop.token() };
                result = service::message::rpc::Contract::success(co_await handler->second(context, message.get("operation"), message.get("payload"), handlerStop.token()));
            }
        } catch (const ruvia::http_error& error) {
            const auto info = error.info();
            result = service::message::rpc::Contract::failure(info.status().value(), info.code(), info.message());
        } catch (const std::exception& error) {
            result = service::message::rpc::Contract::failure(500, "10004", error.what());
        } catch (...) {
            result = service::message::rpc::Contract::failure(500, "10004", "Background operation failed");
        }
        while (true) {
            bool failed = false;
            try {
                co_await RpcReceiptService::saveAndAcknowledge(ruvia::redis(context), context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, id, stream_, kGroup, message.id, RpcReplyRecord{ result });
            } catch (const std::exception& error) {
                failed = true;
                if (!stop.stop_requested()) {
                    LOG_ERROR << "RPC reply persistence: " << error.what();
                }
            }
            if (!failed || stop.stop_requested()) {
                break;
            }
            (void)co_await ruvia::sleep_for(context.worker(), std::chrono::seconds(1), stop);
        }
        const bool wasFull = pending_.size() >= kMaxPending;
        erasePending(message.id);
        if (wasFull) {
            (void)available.send(1);
        }
        if (wake_) {
            (void)wake_->sender.send(1);
        }
    }

    ruvia::task<void> cancellations(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        stream_ = service::message::rpc::Contract::requests(identity.instanceId, identity.index);
        const auto cancelChannel = service::message::rpc::Contract::cancellationChannel(identity.channels, identity.instanceId, identity.index);
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        bool initialized = false;
        while (!stop.stop_requested()) {
            bool failed = false;
            try {
                auto subscription = redis.subscription();
                const std::string_view channels[]{ cancelChannel };
                co_await subscription.subscribe(channels);
                bool confirmed = false;
                while (auto event = co_await subscription.read()) {
                    if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed) {
                        confirmed = true;
                        break;
                    }
                }
                if (!confirmed) {
                    break;
                }
                // Reconcile lost cancellation notifications only on reconnect.
                std::vector<std::shared_ptr<Pending>> active;
                std::vector<std::string> keys;
                for (const auto& [entry, pending] : pending_) {
                    active.push_back(pending);
                    keys.push_back(service::message::rpc::Contract::cancelled(pending->requestId));
                }
                if (!keys.empty()) {
                    const std::vector<std::string_view> views(keys.begin(), keys.end());
                    const auto values = co_await redis.mget(views);
                    for (std::size_t index = 0; index < active.size(); ++index) {
                        if (values[index]) {
                            active[index]->stop.request_stop();
                        }
                    }
                }
                if (!initialized) {
                    // Own the group and its expiry atomically before any
                    // monitor or consumer can report business readiness.
                    co_await service::utils::redis::ensureGroup(redis, stream_, kGroup, kStreamLifetime);
                    ready.set_value();
                    initialized = true;
                }
                while (auto event = co_await subscription.read()) {
                    const auto* message = event->message();
                    if (!message) {
                        continue;
                    }
                    if (const auto group = byRequestId_.find(std::string(message->payload())); group != byRequestId_.end()) {
                        for (const auto& entryId : group->second) {
                            if (const auto pendingIt = pending_.find(entryId); pendingIt != pending_.end()) {
                                pendingIt->second->stop.request_stop();
                            }
                        }
                    }
                }
            } catch (const std::exception& error) {
                if (!initialized) {
                    throw;
                }
                if (stop.stop_requested()) {
                    break;
                }
                LOG_WARN << "RPC cancellation subscription: " << error.what();
                failed = true;
            }
            if (failed) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(100), stop);
            }
        }
    }

    ruvia::task<void> monitor(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        auto [sender, receiver] = ruvia::make_channel<int>(context.worker(), { .capacity_ = 1 });
        wake_.emplace(Wake{ std::move(sender), std::move(receiver) });
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        auto nextLeaseAttempt = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        ready.set_value();
        while (!stop.stop_requested()) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= nextLeaseAttempt) {
                bool leased = false;
                try {
                    co_await service::utils::redis::ensureGroup(redis, stream_, kGroup, kStreamLifetime);
                    leased = true;
                } catch (const std::exception& error) {
                    if (!stop.stop_requested()) {
                        LOG_WARN << "RPC stream lease: " << error.what();
                    }
                }
                nextLeaseAttempt = std::chrono::steady_clock::now() + (leased ? std::chrono::seconds(60) : std::chrono::seconds(1));
            }
            const auto currentNow = std::chrono::steady_clock::now();
            auto next = nextLeaseAttempt;
            while (!deadlines_.empty() && deadlines_.begin()->first <= currentNow) {
                const auto entryId = deadlines_.begin()->second;
                deadlines_.erase(deadlines_.begin());
                if (const auto it = pending_.find(entryId); it != pending_.end()) {
                    it->second->stop.request_stop();
                }
            }
            if (!deadlines_.empty()) {
                next = (std::min)(next, deadlines_.begin()->first);
            }
            const auto remainingMs = std::chrono::duration_cast<std::chrono::milliseconds>(next - currentNow).count();
            const auto notification = co_await wake_->receiver.receive({ .timeout_ = std::chrono::milliseconds((std::max)(std::int64_t{ 1 }, remainingMs)), .stop_token_ = stop });
            if (notification.status() == ruvia::wait_status::worker_stopping) {
                break;
            }
        }
        for (const auto& [entry, pending] : pending_) {
            pending->stop.request_stop();
        }
        wake_.reset();
    }

    ruvia::task<void> run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        auto [available, capacity] = ruvia::make_channel<int>(context.worker(), { .capacity_ = 1 });
        ruvia::task_scope requests(context.worker());
        const ruvia::stop_group lifetime{ stop, requests.token() };
        stop = lifetime.token();
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        const std::vector<std::string> streams{ stream_ };
        std::exception_ptr failure;
        try {
            co_await service::utils::redis::withConsumerNotifications(
                redis,
                context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                context.worker(),
                streams,
                kGroup,
                stop,
                [&](ruvia::channel_receiver<std::uint8_t>& notifications) -> ruvia::task<void> {
                    ready.set_value();
                    bool recovering = true;
                    while (!stop.stop_requested()) {
                        bool failed = false;
                        try {
                            if (pending_.size() >= kMaxPending) {
                                if (!(co_await capacity.receive({ .stop_token_ = stop })).has_value()) {
                                    co_return;
                                }
                                continue;
                            }
                            auto batches = co_await service::utils::redis::consumeGroup(
                                redis,
                                context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                                streams,
                                kGroup,
                                "control",
                                recovering,
                                notifications,
                                stop,
                                std::nullopt,
                                std::min<std::size_t>(32, kMaxPending - pending_.size()),
                                std::chrono::minutes(1),
                                false,
                                kStreamLifetime
                            );
                            for (auto& batch : batches) {
                                for (auto& message : batch.messages) {
                                    if (stop.stop_requested()) {
                                        co_return;
                                    }
                                    if (pending_.contains(message.id)) {
                                        continue;
                                    }
                                    auto pending = std::make_shared<Pending>();
                                    pending->deadline = service::utils::parseInt64(message.get("deadline")).value_or(0);
                                    const auto remainingMs = (std::max)(std::int64_t{ 0 }, pending->deadline - service::message::rpc::Contract::now());
                                    pending->monotonicDeadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(remainingMs);
                                    pending->requestId = std::string(message.get("id"));
                                    const auto messageId = message.id;
                                    insertPending(messageId, pending);
                                    try {
                                        if (wake_) {
                                            (void)wake_->sender.send(1);
                                        }
                                        requests.spawn(process(context, std::move(message), std::move(pending), stop, available));
                                    } catch (...) {
                                        erasePending(messageId);
                                        throw;
                                    }
                                }
                            }
                        } catch (const std::exception& error) {
                            if (stop.stop_requested()) {
                                break;
                            }
                            LOG_ERROR << "RPC consumer: " << error.what();
                            failed = true;
                            recovering = true;
                        }
                        if (failed) {
                            (void)co_await ruvia::sleep_for(context.worker(), std::chrono::seconds(1), stop);
                        }
                    }
                }
            );
        } catch (...) {
            failure = std::current_exception();
        }
        requests.request_stop();
        co_await requests.join();
        if (failure) {
            std::rethrow_exception(failure);
        }
    }

    void insertPending(const std::string& messageId, const std::shared_ptr<Pending>& pending) {
        pending_.emplace(messageId, pending);
        deadlines_.emplace(pending->monotonicDeadline, messageId);
        byRequestId_[pending->requestId].insert(messageId);
    }

    void erasePending(const std::string& messageId) {
        const auto it = pending_.find(messageId);
        if (it == pending_.end()) {
            return;
        }
        deadlines_.erase({ it->second->monotonicDeadline, messageId });
        if (const auto reqIt = byRequestId_.find(it->second->requestId); reqIt != byRequestId_.end()) {
            reqIt->second.erase(messageId);
            if (reqIt->second.empty()) {
                byRequestId_.erase(reqIt);
            }
        }
        pending_.erase(it);
    }

    static constexpr std::size_t kMaxPending = 128;
    static constexpr std::string_view kGroup = "control";
    static constexpr auto kStreamLifetime = std::chrono::seconds(86400);
    std::string stream_;
    std::map<std::string, Handler> handlers_;
    std::unordered_map<std::string, std::shared_ptr<Pending>> pending_;
    std::set<std::pair<std::chrono::steady_clock::time_point, std::string>> deadlines_;
    std::unordered_map<std::string, std::unordered_set<std::string>> byRequestId_;
    std::optional<Wake> wake_;
    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
    std::optional<ruvia::root_task<void>> cancellationsStopped_;
    std::optional<ruvia::root_task<void>> monitorStopped_;
};

} // namespace service::messaging::rpc
