#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_config.h>
#include <ruvia/operation_options.h>
#include <ruvia/stop_token.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/live_port.h"
#include "service/common/message_live.h"
#include "service/common/worker.h"
#include "service/features/messaging/outbox/outbox.service.h"
#include "service/features/messaging/outbox/outbox.transport.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/worker_task.h"

namespace service::messaging::outbox {

// Runs per Service Worker:
// - Every Worker maintains its own WorkerSnapshotEntity health lease in Redis.
// - The coordinator wakes independent delivery lanes on notification, recovery
//   or a durable deadline. PostgreSQL fences claims across lease handovers.
class OutboxRuntime final : private OutboxService {
  public:
    OutboxRuntime(
        observability::RuntimeDiagnostics& observability,
        std::size_t collectorWorkerCount,
        std::size_t serviceWorkerCount,
        ruvia::db_config database,
        Policy policy = {}
    ) : OutboxService(observability, collectorWorkerCount, serviceWorkerCount, policy),
        database_(std::move(database)) {}

    OutboxRuntime(const OutboxRuntime&) = delete;
    OutboxRuntime& operator=(const OutboxRuntime&) = delete;

    ~OutboxRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker) {
        if (running_.exchange(true)) {
            return;
        }
        stopSource_ = std::make_unique<ruvia::stop_source>();
        try {
            service::utils::startWorkerTask(worker, stopSource_->token(), stopped_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
                return run(context, ready, stop);
            });
        } catch (...) {
            stop();
            throw;
        }
    }

    void stop() noexcept {
        if (!running_.exchange(false)) {
            return;
        }
        if (stopSource_) {
            stopSource_->request_stop();
            service::utils::joinWorkerTask(stopped_);
        }
        stopSource_.reset();
    }

  private:
    using Wake = service::utils::WorkerWake;

    // Owned by run() on this Worker; join all readers before releasing the latches.
    struct Schedule final {
        Wake business;
        Wake refresh;
        Wake vpn;
        Wake metrics;
        bool coordinator{};

        void notify() noexcept {
            business.notify();
            refresh.notify();
            vpn.notify();
            metrics.notify();
        }
    };

    ruvia::task<void> deliver(ruvia::web_worker_context& context, Schedule& schedule, Lane lane, Wake& wake, ruvia::stop_token stop) {
        std::optional<Clock::time_point> deadline;
        while (!stop.stop_requested()) {
            const auto timeout = deadline ? ruvia::operation_deadline(*deadline).timeout() : std::nullopt;
            (void)co_await wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
            deadline.reset();
            while (schedule.coordinator && !stop.stop_requested()) {
                try {
                    observability_.incrementCounter("iot_engine_outbox_dispatch_checks_total");
                    if (!co_await dispatch(context, lane, stop)) {
                        deadline = co_await nextAvailable(context, lane);
                        break;
                    }
                    schedule.metrics.notify();
                    // Dead-letter transitions also enqueue a system refresh.
                    if (lane != Lane::Refresh) {
                        schedule.refresh.notify();
                    }
                } catch (const std::exception& error) {
                    observability_.incrementCounter("iot_engine_outbox_dispatch_failures_total");
                    LOG_ERROR << "outbox dispatch failed: " << error.what();
                    deadline = Clock::now() + std::chrono::milliseconds(250);
                    break;
                }
            }
        }
    }

    ruvia::task<void> maintain(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop) {
        auto diagnostics = Clock::now();
        auto cleanup = Clock::now();
        auto earliestSample = Clock::now();
        bool dirty = false;
        bool wasCoordinator = false;
        while (!stop.stop_requested()) {
            if (wasCoordinator != schedule.coordinator) {
                wasCoordinator = schedule.coordinator;
                diagnostics = Clock::now();
                dirty = wasCoordinator;
                if (!wasCoordinator) {
                    oldestOutboxAtMs_ = 0;
                    updateAgeAlert();
                    updateAlert("outbox_pending", 0, policy_.pendingAlertThreshold);
                    updateAlert("outbox_dead_lettered", 0, policy_.deadLetterAlertThreshold);
                    observability_.setGauge("iot_engine_outbox_pending", 0);
                    observability_.setGauge("iot_engine_outbox_dead_lettered", 0);
                    observability_.setGauge("iot_engine_outbox_oldest_age_ms", 0);
                }
            }
            if (schedule.coordinator && dirty && Clock::now() >= earliestSample) {
                try {
                    co_await collectMetrics(context);
                    dirty = false;
                    earliestSample = Clock::now() + std::chrono::milliseconds(250);
                } catch (const std::exception& error) {
                    observability_.incrementCounter("iot_engine_metrics_collection_failures_total");
                    LOG_ERROR << "metrics collection failed: " << error.what();
                    earliestSample = Clock::now() + std::chrono::seconds(1);
                }
            }
            if (schedule.coordinator && policy_.receiptRetentionDays > 0 && Clock::now() >= cleanup) {
                try {
                    cleanup = co_await cleanupReceipts(context);
                } catch (const std::exception& error) {
                    observability_.incrementCounter("iot_engine_outbox_receipt_cleanup_failures_total");
                    LOG_ERROR << "outbox cleanup failed: " << error.what();
                    cleanup = Clock::now() + std::chrono::seconds(1);
                }
            }
            if (const auto age = nextAgeAlert(); age && Clock::now() >= *age) {
                updateAgeAlert();
                diagnostics = Clock::now();
            }
            if (Clock::now() >= diagnostics) {
                try {
                    co_await publishDiagnostics(context);
                } catch (const std::exception& error) {
                    LOG_ERROR << "worker health lease: " << error.what();
                }
                diagnostics = Clock::now() + std::chrono::seconds(5);
            }
            auto deadline = diagnostics;
            if (schedule.coordinator) {
                if (policy_.receiptRetentionDays > 0) {
                    deadline = (std::min)(deadline, cleanup);
                }
                if (dirty) {
                    deadline = (std::min)(deadline, earliestSample);
                }
                if (const auto age = nextAgeAlert()) {
                    deadline = (std::min)(deadline, *age);
                }
            }
            const auto status = co_await schedule.metrics.wait({ .timeout_ = ruvia::operation_deadline(deadline).timeout(), .stop_token_ = stop });
            dirty = dirty || status == ruvia::wait_status::value;
        }
    }

    ruvia::task<void> run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const std::string holderId = identity.instanceId + ":" + std::to_string(identity.index);
        using service::utils::redis::RedisLeaseSet;
        constexpr std::string_view leaseKey = "iot:coordinator:outbox:lease";
        constexpr auto leaseTtl = std::chrono::seconds(5);
        // Bound both lease operations plus the renewal delay below the TTL.
        const auto redis = ruvia::redis(context).with_options({ .timeout_ = std::chrono::seconds(1) });
        Schedule schedule{ Wake(context.worker()), Wake(context.worker()), Wake(context.worker()), Wake(context.worker()) };
        const auto& hub = context.worker_state<std::shared_ptr<common::LivePort>>();
        const auto subscription = hub->watch(
            { message::live::outboxNotifyChannel(identity.channels) },
            [&schedule](std::string_view, std::string_view) {
                if (schedule.coordinator) {
                    schedule.notify();
                }
            },
            [&schedule](bool ready) {
                if (ready && schedule.coordinator) {
                    schedule.notify();
                }
            }
        );
        ruvia::task_group tasks(context.worker());
        const ruvia::stop_group lifetime({ stop, tasks.token() });
        tasks.spawn(deliver(context, schedule, Lane::Business, schedule.business, lifetime.token()));
        tasks.spawn(deliver(context, schedule, Lane::Refresh, schedule.refresh, lifetime.token()));
        tasks.spawn(deliver(context, schedule, Lane::Vpn, schedule.vpn, lifetime.token()));
        tasks.spawn(maintain(context, schedule, lifetime.token()));
        ready.set_value();
        constexpr auto renewalDelay = std::chrono::seconds(2);
        const auto leasing = redis.with_options({ .stop_token_ = lifetime.token() });
        while (!lifetime.token().stop_requested()) {
            // One group per lease. Only this Worker cancels its socket wait;
            // always retire the old session before trying to acquire again.
            ruvia::task_group listener(context.worker());
            try {
                if (co_await RedisLeaseSet::acquire(leasing, leaseKey, holderId, leaseTtl)) {
                    schedule.coordinator = true;
                    observability_.setGauge("iot_engine_outbox_coordinator_active", 1);
                    if (!lifetime.token().stop_requested()) {
                        listener.spawn(listenForOutboxChanges(context.worker(), database_, listener.token(), [&schedule] {
                            schedule.notify();
                        }));
                    }
                    while (co_await ruvia::sleep_for(context.worker(), renewalDelay, lifetime.token()) == ruvia::sleep_status::elapsed) {
                        if (!co_await RedisLeaseSet::renewIfOwned(leasing, leaseKey, holderId, leaseTtl)) {
                            break;
                        }
                    }
                }
            } catch (const std::exception& error) {
                if (!lifetime.token().stop_requested()) {
                    LOG_WARN << "outbox coordinator lease error: " << error.what();
                }
            }
            listener.request_stop();
            if (schedule.coordinator && !lifetime.token().stop_requested()) {
                schedule.coordinator = false;
                observability_.setGauge("iot_engine_outbox_coordinator_active", 0);
                schedule.notify();
            }
            co_await listener.join();
            (void)co_await ruvia::sleep_for(context.worker(), renewalDelay, lifetime.token());
        }
        co_await tasks.join();
        if (schedule.coordinator) {
            try {
                (void)co_await RedisLeaseSet::releaseIfOwned(redis, leaseKey, holderId);
            } catch (const std::exception& error) {
                LOG_WARN << "outbox coordinator lease release: " << error.what();
            }
        }
        observability_.setGauge("iot_engine_outbox_coordinator_active", 0);
        try {
            co_await retireDiagnostics(context);
        } catch (const std::exception& error) {
            LOG_WARN << "worker health lease retirement: " << error.what();
        }
    }

    ruvia::db_config database_;
    std::unique_ptr<ruvia::stop_source> stopSource_;
    std::optional<ruvia::root_task<void>> stopped_;
    std::atomic_bool running_{ false };
};

} // namespace service::messaging::outbox
