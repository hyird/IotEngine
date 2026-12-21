#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <exception>
#include <optional>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/redis_subscription.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/message_live.h"
#include "service/features/vpn/vpn.service.h"
#include "service/utils/log.h"
#include "service/utils/worker_task.h"

namespace service::vpn {

// The service outlives this Worker-local driver. RPC business operations use the
// service directly, including when background synchronization is disabled.
class VpnHubRuntime final {
  public:
    explicit VpnHubRuntime(VpnHubService& service) : service_(service) {}

    VpnHubRuntime(const VpnHubRuntime&) = delete;
    VpnHubRuntime& operator=(const VpnHubRuntime&) = delete;

    ~VpnHubRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker) {
        if (stopped_) {
            return;
        }
        stop_.emplace();
        service::utils::startWorkerTask(worker, stop_->token(), stopped_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
            return run(context, ready, stop);
        });
    }

    void stop() noexcept {
        if (stop_) {
            stop_->request_stop();
            service::utils::joinWorkerTask(stopped_);
            stop_.reset();
        }
    }

  private:
    static ruvia::task<void> readNotifications(
        ruvia::redis_subscription& subscription,
        std::string authChannel,
        std::atomic<bool>& authPending,
        service::utils::WorkerWake& wake,
        std::exception_ptr& failure
    ) {
        try {
            while (const auto event = co_await subscription.read()) {
                if (const auto* message = event->message()) {
                    if (message->channel() == authChannel) {
                        authPending.store(true, std::memory_order_release);
                    }
                    // Wake coalescing is safe: authPending is tracked atomically and
                    // schedule deadlines live in Redis, not in this wake latch.
                    wake.notify();
                }
            }
        } catch (...) {
            failure = std::current_exception();
        }
        wake.close();
    }

    ruvia::task<void> watch(ruvia::web_worker_context& context, ruvia::stop_token stop) {
        ruvia::task_group reads(context.worker());
        const ruvia::stop_group readStop{ stop, reads.token() };
        auto subscription = ruvia::redis(context).with_options({ .stop_token_ = readStop.token() }).subscription();
        const auto scheduleChannel = service_.scheduleChannel();
        const auto authChannel = service::message::live::channel(
            context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
            service::message::live::topic::kAuth
        );
        const std::array<std::string_view, 2> channels{ scheduleChannel, authChannel };
        co_await subscription.subscribe(channels);
        // Confirm before reading durable deadlines: an intervening change then
        // appears either in the snapshot or in this connection's message queue.
        bool scheduleConfirmed = false;
        bool authConfirmed = false;
        std::atomic<bool> authPending{ false };
        while (!stop.stop_requested() && (!scheduleConfirmed || !authConfirmed)) {
            const auto event = co_await subscription.read();
            if (!event) {
                co_return;
            }
            if (const auto* confirmation = event->confirmation(); confirmation && confirmation->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed) {
                if (confirmation->name() == scheduleChannel) {
                    scheduleConfirmed = true;
                } else if (confirmation->name() == authChannel) {
                    authConfirmed = true;
                }
            } else if (const auto* message = event->message(); message && message->channel() == authChannel) {
                authPending.store(true, std::memory_order_release);
            }
        }
        if (!scheduleConfirmed || !authConfirmed) {
            co_return;
        }
        service::utils::WorkerWake wake(context.worker());
        std::exception_ptr readerFailure;
        std::exception_ptr failure;
        reads.spawn(readNotifications(subscription, authChannel, authPending, wake, readerFailure));
        try {
            while (!stop.stop_requested()) {
                if (authPending.exchange(false, std::memory_order_acq_rel)) {
                    // Coalesced across Workers in Redis so disabled/revoked users lose Hub access once immediately.
                    co_await service_.scheduleImmediate(context);
                }
                co_await service_.executeDue(context, stop);
                if (authPending.load(std::memory_order_acquire)) {
                    continue;
                }
                const auto deadline = co_await service_.nextDeadline(context);
                const auto wakeStatus = deadline ? co_await wake.wait({ .timeout_ = *deadline, .stop_token_ = stop })
                                                 : co_await wake.wait({ .stop_token_ = stop });
                if (wakeStatus != ruvia::wait_status::value &&
                    wakeStatus != ruvia::wait_status::timed_out) {
                    break;
                }
            }
        } catch (...) {
            failure = std::current_exception();
        }
        // Deadline timeouts affect only the local wake latch. The healthy Pub/Sub
        // connection stays open until cancellation or a real connection failure.
        reads.request_stop();
        subscription.abort();
        co_await reads.join();
        if (failure) {
            std::rethrow_exception(failure);
        }
        if (readerFailure) {
            std::rethrow_exception(readerFailure);
        }
    }

    ruvia::task<void> run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        co_await service_.initialize(context);
        ready.set_value();
        while (!stop.stop_requested()) {
            bool failed = false;
            try {
                co_await watch(context, stop);
            } catch (const std::exception& error) {
                if (!stop.stop_requested()) {
                    LOG_WARN << "VPN deadline scheduler failed: " << error.what();
                    failed = true;
                }
            }
            if (failed) {
                // Connection/operation recovery only; business retry deadlines
                // stay durable and are claimed rather than rescanned here.
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::seconds(5), stop);
            }
        }
    }

    VpnHubService& service_;
    std::optional<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
};

} // namespace service::vpn
