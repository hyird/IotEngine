#include "service/features/messaging/messaging.runtime.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/app.h>
#include <ruvia/operation_options.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_timer.h>

#include "service/common/live/live.message.h"
#include "service/common/vpn/vpn.message.h"
#include "service/features/messaging/outbox/outbox.transport.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::messaging::outbox {
namespace {

constexpr auto kRetryDelay = std::chrono::milliseconds(250);
constexpr auto kHealthInterval = std::chrono::seconds(5);

// 数据库触发器通知的主题。重新监听后全部刷新一次，补上断开期间的变更。
constexpr std::array kDatabaseTopics{
    message::live::topic::kAccess,
    message::live::topic::kAlert,
    message::live::topic::kAlertRule,
    message::live::topic::kAuth,
    message::live::topic::kCommand,
    message::live::topic::kDeliveryTarget,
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

// 只在 LISTEN 会话存续期间调度。断开时先停止准入、结算并等待所有在途任务。
struct Schedule final {
    struct Delivery final {
        infra::WakeLatch wake;
        bool active{};
        bool requested{ true };

        void request() noexcept {
            if (!std::exchange(requested, true) && !active) {
                wake.notify();
            }
        }
    };

    Schedule(const ruvia::worker_ref& worker, const std::function<void(std::string_view)>& onChange)
        : business{ infra::WakeLatch(worker) }, vpn{ infra::WakeLatch(worker) }, reports(worker), refresh(worker), offline(worker), metrics(worker), onChange(onChange) {}

    Delivery business;
    Delivery vpn;
    infra::WakeLatch reports;
    infra::WakeLatch refresh;
    infra::WakeLatch offline;
    infra::WakeLatch metrics;
    const std::function<void(std::string_view)>& onChange;
    message::live::ChangeSet changes;
    bool dirty{ true };

    void changed(std::string_view topic, std::string_view ids) {
        onChange(topic);
        changes.add(topic, ids);
        refresh.notify();
    }

    void sample() noexcept {
        if (!std::exchange(dirty, true)) {
            metrics.notify();
        }
    }
};

void Reports::notify(Changes changes) {
    const auto merge = [](std::optional<std::string>& pending, std::optional<std::string>& incoming) {
        if (!incoming) {
            return;
        }
        constexpr auto limit = 37 * message::live::kMaximumIds; // UUID 和分隔符
        if (incoming->empty() || incoming->size() + (pending ? pending->size() : 0) >= limit) {
            pending.emplace();
        } else if (!pending) {
            pending = std::move(incoming);
        } else if (!pending->empty()) {
            pending->append(",").append(*incoming);
        }
    };
    {
        std::lock_guard lock(mutex_);
        merge(changes_.alerts, changes.alerts);
        merge(changes_.commands, changes.commands);
        if (std::exchange(pending_, true)) {
            return;
        }
    }
    (void)worker_.defer_completion([self = shared_from_this()] {
        Changes ready;
        {
            std::lock_guard lock(self->mutex_);
            self->pending_ = false;
            ready = std::exchange(self->changes_, {});
        }
        // 断线期间没有调度器，重连时会读待办并刷新全部主题。
        if (auto* schedule = self->schedule_) {
            schedule->reports.notify();
            schedule->sample();
            if (ready.alerts) {
                schedule->changed(message::live::topic::kAlert, *ready.alerts);
            }
            if (ready.commands) {
                schedule->changed(message::live::topic::kCommand, *ready.commands);
            }
        }
    });
}

void OutboxRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return run(context, ready, stop);
    });
}

void OutboxRuntime::receive(Schedule& schedule, std::string_view payload) {
    constexpr std::string_view live = "live ";
    if (payload.starts_with(live)) {
        const auto change = payload.substr(live.size());
        const auto separator = change.find(' ');
        schedule.changed(change.substr(0, separator), change.substr(separator + 1));
    } else if (payload == "alert") {
        schedule.offline.notify();
    } else if (payload == "outbox" || payload == "outbox:vpn") {
        auto& delivery = payload == "outbox" ? schedule.business : schedule.vpn;
        delivery.request();
        if (payload == "outbox") {
            schedule.reports.notify();
        }
        schedule.sample();
    }
}

ruvia::task<void> OutboxRuntime::deliver(ruvia::web_worker_context& context, Schedule& schedule, Lane lane, ruvia::stop_token stop) {
    auto& delivery = lane == Lane::Business ? schedule.business : schedule.vpn;
    std::optional<Clock::time_point> deadline;
    while (!stop.stop_requested()) {
        if (!delivery.requested && (!deadline || Clock::now() < *deadline)) {
            const auto timeout = deadline ? ruvia::operation_deadline(*deadline).timeout() : std::nullopt;
            (void)co_await delivery.wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
            continue;
        }
        deadline.reset();
        delivery.active = true;
        Acknowledgements published;
        bool failed = false;
        for (;;) {
            // 断线或停机后只结算已执行的动作，不再领取新批次。
            const bool admit = !failed && !stop.stop_requested();
            if (!admit && published.empty()) {
                break;
            }
            if (admit) {
                // 此前的通知已包含在下一次快照中，查询期间到达的通知必须保留。
                delivery.requested = false;
            }
            try {
                const bool settling = !published.empty();
                auto batch = co_await advance(context, lane, std::exchange(published, {}), admit);
                if (settling) {
                    schedule.sample();
                }
                if (!admit || stop.stop_requested()) {
                    break;
                }
                if (!batch.rows) {
                    deadline = batch.deadline;
                    break;
                }
                co_await publish(context, batch, published, stop);
                if (published.empty()) {
                    schedule.sample();
                }
            } catch (const std::exception& error) {
                observability_.incrementCounter("iot_engine_outbox_dispatch_failures_total");
                LOG_ERROR << "outbox dispatch failed: " << error.what();
                failed = true;
            }
        }
        if (failed && co_await ruvia::sleep_for(context.worker(), kRetryDelay, stop) == ruvia::sleep_status::elapsed) {
            delivery.requested = true;
        }
        delivery.active = false;
    }
}

ruvia::task<void> OutboxRuntime::relay(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop) {
    std::optional<std::chrono::milliseconds> retry;
    while (!stop.stop_requested()) {
        (void)co_await schedule.refresh.wait({ .timeout_ = retry, .stop_token_ = stop });
        retry.reset();
        if (stop.stop_requested()) {
            break;
        }
        // 转发期间到达的变更合并到下一轮。
        const auto changes = std::exchange(schedule.changes, {});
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
        if (stop.stop_requested()) {
            break;
        }
        try {
            deadline = co_await checkOffline(context, stop);
        } catch (const std::exception& error) {
            LOG_ERROR << "offline alert check failed: " << error.what();
            deadline = Clock::now() + kRetryDelay;
        }
    }
}

ruvia::task<void> OutboxRuntime::publishHealth(ruvia::web_worker_context& context) {
    try {
        co_await publishDiagnostics(context);
    } catch (const std::exception& error) {
        LOG_ERROR << "worker health snapshot: " << error.what();
    }
}

ruvia::task<void> OutboxRuntime::maintain(ruvia::web_worker_context& context, Schedule& schedule, ruvia::stop_token stop) {
    auto diagnostics = Clock::now();
    auto outboxCleanup = policy_.retentionDays > 0 ? diagnostics : Clock::time_point::max();
    auto earliestSample = diagnostics;
    while (!stop.stop_requested()) {
        if (schedule.dirty && Clock::now() >= earliestSample) {
            schedule.dirty = false;
            try {
                co_await collectMetrics(context);
                diagnostics = Clock::now() + kHealthInterval;
                earliestSample = Clock::now() + std::chrono::milliseconds(250);
            } catch (const std::exception& error) {
                schedule.dirty = true;
                observability_.incrementCounter("iot_engine_metrics_collection_failures_total");
                LOG_ERROR << "metrics collection failed: " << error.what();
                earliestSample = Clock::now() + std::chrono::seconds(1);
            }
        }
        if (!stop.stop_requested() && Clock::now() >= outboxCleanup) {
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
            co_await publishHealth(context);
            diagnostics = Clock::now() + kHealthInterval;
        }
        auto deadline = (std::min)(diagnostics, outboxCleanup);
        if (schedule.dirty) {
            deadline = (std::min)(deadline, earliestSample);
        }
        if (const auto age = nextAgeAlert()) {
            deadline = (std::min)(deadline, *age);
        }
        (void)co_await schedule.metrics.wait({ .timeout_ = ruvia::operation_deadline(deadline).timeout(), .stop_token_ = stop });
    }
}

ruvia::task<void> OutboxRuntime::dispatch(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& worker = context.worker();
    auto& reports = *context.worker_state<std::shared_ptr<Reports>>();
    // 监听组件先于所有采集任务就绪，重连不改变所属 Worker。
    reports.worker_ = worker;
    while (!stop.stop_requested()) {
        ChangeListener listener(worker);
        if (!co_await listener.connect(*database_, stop, ready.signalled())) {
            break;
        }
        // 首次投影在 LISTEN 就绪后启动。断线期间可能丢通知，重连时再读一次。
        if (ready.signalled()) {
            onChange_({});
        }

        Schedule schedule(worker, onChange_);
        for (const auto topic : kDatabaseTopics) {
            schedule.changes.add(topic, {});
        }
        schedule.refresh.notify();
        schedule.offline.notify();
        observability_.setGauge("iot_engine_outbox_dispatch_active", 1);
        ruvia::task_group tasks(worker);
        const ruvia::stop_group lifetime({ stop, tasks.token() });
        std::exception_ptr failure;
        try {
            tasks.spawn(deliver(context, schedule, Lane::Business, lifetime.token()));
            tasks.spawn(deliver(context, schedule, Lane::Vpn, lifetime.token()));
            tasks.spawn(deliverReports(context, schedule.reports, lifetime.token(), [&schedule] {
                schedule.sample();
            }));
            tasks.spawn(relay(context, schedule, lifetime.token()));
            tasks.spawn(watchOffline(context, schedule, lifetime.token()));
            tasks.spawn(maintain(context, schedule, lifetime.token()));
            reports.schedule_ = &schedule;
            ready.markReady();
            co_await listener.listenForChanges(lifetime.token(), [this, &schedule](std::string_view payload) {
                receive(schedule, payload);
            });
        } catch (...) {
            failure = std::current_exception();
        }
        reports.schedule_ = nullptr;
        tasks.request_stop();
        co_await tasks.join();
        observability_.setGauge("iot_engine_outbox_dispatch_active", 0);
        if (failure) {
            std::rethrow_exception(failure);
        }
        if (!stop.stop_requested()) {
            co_await publishHealth(context);
        }
    }
}

ruvia::task<void> OutboxRuntime::run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop) {
    if (database_) {
        try {
            co_await dispatch(context, ready, stop);
        } catch (const std::exception& error) {
            if (!ready.signalled()) {
                throw;
            }
            if (!stop.stop_requested()) {
                // 监听会话也持有进程互斥锁，不能只停调度而让其余 Worker 继续写入。
                tasks_.fail(error.what());
                ruvia::app().request_stop();
            }
        }
    } else {
        ready.markReady();
        while (!stop.stop_requested()) {
            co_await publishHealth(context);
            if (co_await ruvia::sleep_for(context.worker(), kHealthInterval, stop) != ruvia::sleep_status::elapsed) {
                break;
            }
        }
    }
    try {
        co_await retireDiagnostics(context);
    } catch (const std::exception& error) {
        LOG_WARN << "worker health snapshot retirement: " << error.what();
    }
}

} // namespace service::messaging::outbox
