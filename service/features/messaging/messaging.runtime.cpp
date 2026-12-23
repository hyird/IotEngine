#include "service/features/messaging/messaging.runtime.h"

#include <array>

#include "service/common/vpn/vpn.message.h"
#include "service/infra/redis/lease.h"
#include "service/infra/worker/task_group.h"

namespace service::messaging::outbox {
namespace {

constexpr auto kRetryDelay = std::chrono::milliseconds(250);

// 数据库触发器通知的主题。重新监听后全部刷新一次，补上断开期间的变更。
constexpr std::array kDatabaseTopics{
    message::live::topic::kAccess,
    message::live::topic::kAlert,
    message::live::topic::kAlertRule,
    message::live::topic::kAuth,
    message::live::topic::kCommand,
    message::live::topic::kDevice,
    message::live::topic::kDeviceGroup,
    message::live::topic::kEdge,
    message::live::topic::kEdgeDtu,
    message::live::topic::kEdgeGroup,
    message::live::topic::kEdgeIo,
    message::live::topic::kGb28181,
    message::live::topic::kLink,
    message::live::topic::kProtocol,
    message::live::topic::kSync,
    message::live::topic::kVpn,
    message::vpn::kHubReleaseTopic,
};

} // namespace

void OutboxRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return run(context, ready, stop);
    });
}

void OutboxRuntime::receive(Schedule& schedule, std::optional<std::string_view> payload) {
    constexpr std::string_view live = "live ";
    if (!payload) {
        for (const auto topic : kDatabaseTopics) {
            schedule.changes.add(topic, {});
        }
        schedule.refresh.notify();
        schedule.offline.notify();
        schedule.deliver();
    } else if (payload->starts_with(live)) {
        const auto change = payload->substr(live.size());
        const auto separator = change.find(' ');
        schedule.changes.add(change.substr(0, separator), change.substr(separator + 1));
        schedule.refresh.notify();
    } else if (*payload == "alert") {
        schedule.offline.notify();
    } else {
        schedule.deliver();
    }
}

ruvia::task<void> OutboxRuntime::deliver(ruvia::web_worker_context& context, Schedule& schedule, Lane lane, Wake& wake, ruvia::stop_token stop) {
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
            } catch (const std::exception& error) {
                observability_.incrementCounter("iot_engine_outbox_dispatch_failures_total");
                LOG_ERROR << "outbox dispatch failed: " << error.what();
                deadline = Clock::now() + kRetryDelay;
                break;
            }
        }
    }
}

ruvia::task<void> OutboxRuntime::relay(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop) {
    std::optional<std::chrono::milliseconds> retry;
    while (!stop.stop_requested()) {
        (void)co_await schedule.refresh.wait({ .timeout_ = retry, .stop_token_ = stop });
        retry.reset();
        // 转发期间到达的变更合并到下一轮；失去协调权后由继任者整体刷新。
        const auto changes = std::exchange(schedule.changes, {});
        if (!schedule.coordinator) {
            continue;
        }
        try {
            co_await refresh(context, changes);
        } catch (const std::exception& error) {
            LOG_WARN << "live change relay failed: " << error.what();
            for (const auto& [topic, ids] : changes.topics) {
                schedule.changes.add(topic, ids ? message::live::joinIds(std::vector<std::string>(ids->begin(), ids->end())) : std::string{});
            }
            retry = kRetryDelay;
        }
    }
}

ruvia::task<void> OutboxRuntime::watchOffline(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop) {
    std::optional<Clock::time_point> deadline;
    while (!stop.stop_requested()) {
        const auto timeout = deadline ? ruvia::operation_deadline(*deadline).timeout() : std::nullopt;
        (void)co_await schedule.offline.wait({ .timeout_ = timeout, .stop_token_ = stop });
        deadline.reset();
        if (!schedule.coordinator || stop.stop_requested()) {
            continue;
        }
        try {
            deadline = co_await checkOffline(context, stop);
        } catch (const std::exception& error) {
            LOG_ERROR << "offline alert check failed: " << error.what();
            deadline = Clock::now() + kRetryDelay;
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
            if (wasCoordinator && policy_.retentionDays > 0) {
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
                outboxCleanup = co_await cleanup(context);
            } catch (const std::exception& error) {
                observability_.incrementCounter("iot_engine_outbox_cleanup_failures_total");
                LOG_ERROR << "outbox cleanup failed: " << error.what();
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
    ruvia::task_group tasks(context.worker());
    const ruvia::stop_group lifetime({ stop, tasks.token() });
    tasks.spawn(deliver(context, schedule, Lane::Business, schedule.business, lifetime.token()));
    tasks.spawn(deliver(context, schedule, Lane::Vpn, schedule.vpn, lifetime.token()));
    tasks.spawn(relay(context, schedule, lifetime.token()));
    tasks.spawn(watchOffline(context, schedule, lifetime.token()));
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
                    listener.spawn(listenForChanges(context.worker(), database_, listener.token(), [&schedule](std::optional<std::string_view> payload) {
                        receive(schedule, payload);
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
            observability_.setGauge("iot_engine_outbox_coordinator_active", 0);
            schedule.offline.notify();
            schedule.deliver();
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
