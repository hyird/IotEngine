#include "service/features/messaging/messaging.runtime.h"

#include "service/common/live/live.port.h"
#include "service/infra/redis/lease.h"
#include "service/infra/worker/task_group.h"

namespace service::messaging::outbox {

void OutboxRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return run(context, ready, stop);
    });
}

ruvia::task<void> OutboxRuntime::deliver(ruvia::web_worker_context& context, Schedule& schedule, Lane lane, Wake& wake, ruvia::stop_token stop) {
    std::optional<Clock::time_point> deadline;
    while (!stop.stop_requested()) {
        const auto timeout = deadline ? ruvia::operation_deadline(*deadline).timeout() : std::nullopt;
        (void)co_await wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
        deadline.reset();
        while (schedule.coordinator && !stop.stop_requested()) {
            try {
                if (lane == Lane::Offline) {
                    deadline = co_await checkOffline(context, stop);
                    break;
                }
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

ruvia::task<void> OutboxRuntime::maintain(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop) {
    auto diagnostics = Clock::now();
    auto outboxCleanup = Clock::time_point::max();
    auto earliestSample = Clock::now();
    bool dirty = false;
    bool wasCoordinator = false;
    while (!stop.stop_requested()) {
        if (wasCoordinator != schedule.coordinator) {
            wasCoordinator = schedule.coordinator;
            diagnostics = Clock::now();
            dirty = wasCoordinator;
            if (wasCoordinator && policy_.receiptRetentionDays > 0) {
                outboxCleanup = diagnostics;
            }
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
        if (schedule.coordinator && Clock::now() >= outboxCleanup) {
            try {
                outboxCleanup = co_await cleanupReceipts(context);
            } catch (const std::exception& error) {
                observability_.incrementCounter("iot_engine_outbox_receipt_cleanup_failures_total");
                LOG_ERROR << "outbox receipt cleanup failed: " << error.what();
                outboxCleanup = Clock::now() + std::chrono::seconds(1);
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
            deadline = (std::min)(deadline, outboxCleanup);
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

ruvia::task<void> OutboxRuntime::run(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const std::string holderId = identity.instanceId + ":" + std::to_string(identity.index);
    using service::infra::redis::KeyLease;
    constexpr std::string_view leaseKey = "iot:coordinator:outbox:lease";
    constexpr auto leaseTtl = std::chrono::seconds(5);
    // Bound both lease operations plus the renewal delay below the TTL.
    const auto redis = ruvia::redis(context).with_options({ .timeout_ = std::chrono::seconds(1) });
    Schedule schedule{ Wake(context.worker()), Wake(context.worker()), Wake(context.worker()), Wake(context.worker()), Wake(context.worker()) };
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
    tasks.spawn(deliver(context, schedule, Lane::Offline, schedule.offline, lifetime.token()));
    tasks.spawn(maintain(context, schedule, lifetime.token()));
    ready.markReady();
    constexpr auto renewalDelay = std::chrono::seconds(2);
    const auto leasing = redis.with_options({ .stop_token_ = lifetime.token() });
    while (!lifetime.token().stop_requested()) {
        // One group per lease. Only this Worker cancels its socket wait;
        // always retire the old session before trying to acquire again.
        ruvia::task_group listener(context.worker());
        try {
            if (co_await KeyLease::acquire(leasing, leaseKey, holderId, leaseTtl)) {
                schedule.coordinator = true;
                observability_.setGauge("iot_engine_outbox_coordinator_active", 1);
                if (!lifetime.token().stop_requested()) {
                    listener.spawn(listenForOutboxChanges(context.worker(), database_, listener.token(), [&schedule](std::optional<std::string_view> payload) {
                        if (!payload || *payload == "alert") {
                            schedule.offline.notify();
                        }
                        if (!payload || payload->empty()) {
                            schedule.notify();
                        }
                    }));
                }
                while (co_await ruvia::sleep_for(context.worker(), renewalDelay, lifetime.token()) == ruvia::sleep_status::elapsed) {
                    if (!co_await KeyLease::renewIfOwned(leasing, leaseKey, holderId, leaseTtl)) {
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
            schedule.offline.notify();
            observability_.setGauge("iot_engine_outbox_coordinator_active", 0);
            schedule.notify();
        }
        co_await listener.join();
        (void)co_await ruvia::sleep_for(context.worker(), renewalDelay, lifetime.token());
    }
    co_await tasks.join();
    if (schedule.coordinator) {
        try {
            (void)co_await KeyLease::releaseIfOwned(redis, leaseKey, holderId);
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

} // namespace service::messaging::outbox
