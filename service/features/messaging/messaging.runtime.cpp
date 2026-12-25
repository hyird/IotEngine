#include "service/features/messaging/messaging.runtime.h"

#include <chrono>
#include <exception>

#include <ruvia/worker_timer.h>

#include "service/infra/logging/log.h"

namespace service::messaging::outbox {
namespace {
using namespace std::chrono_literals;
constexpr auto kRetryDelay = 250ms;
} // namespace

void OutboxRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t task) {
        ready.markReady();
        switch (task) {
            case 0:
                return deliver(context, Lane::Business, stop);
            case 1:
                return deliver(context, Lane::Vpn, stop);
            case 2:
                return access::delivery::dispatch(context, queues_.reports, stop, [this](std::uint64_t count, bool retryFinished) {
                    if (count) {
                        recordPublished(count);
                    } else if (retryFinished) {
                        queues_.metrics.request();
                    }
                    // 旧的已发布事件在最后一次重试结束后才可回收，可能早于原有截止。
                    if (retryFinished && policy_.retentionDays > 0) {
                        queues_.retention.request();
                    }
                });
            case 3:
                return monitor(context, stop);
            default:
                return prune(context, stop);
        }
    });
}

ruvia::task<void> OutboxRuntime::deliver(ruvia::web_worker_context& context, Lane lane, ruvia::stop_token stop) {
    auto& actions = lane == Lane::Business ? queues_.business : queues_.vpn;
    infra::WorkSignal::Waiter work(actions.signal, context.worker());
    ruvia::task_group tasks(context.worker());
    const ruvia::stop_group lifetime({ stop, tasks.token() });
    const auto token = lifetime.token();
    Deadline deadline;
    std::exception_ptr failure;
    try {
        while (co_await work.next(token, deadline)) {
            try {
                // 只串行认领，慢动作和结算不占用下次选批权。
                deadline = co_await advance(context, lane, tasks, token);
            } catch (const std::exception& error) {
                if (infra::workerCancelled(context, error)) {
                    break;
                }
                observability_.incrementCounter("iot_engine_outbox_dispatch_failures_total");
                LOG_ERROR << "outbox dispatch failed: " << error.what();
                deadline = Clock::now() + kRetryDelay;
            }
        }
    } catch (...) {
        failure = std::current_exception();
    }
    tasks.request_stop();
    co_await tasks.join();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

ruvia::task<void> OutboxRuntime::monitor(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    infra::WorkSignal::Waiter work(queues_.metrics, context.worker());
    Deadline deadline;
    while (co_await work.next(stop, deadline)) {
        const auto delay = queues_.earliestSample - Clock::now();
        if (delay > Clock::duration::zero() && co_await ruvia::sleep_for(context.worker(), delay, stop) != ruvia::sleep_status::elapsed) {
            break;
        }
        work.consume();
        try {
            deadline = co_await collectMetrics(context);
            queues_.earliestSample = Clock::now() + 250ms;
        } catch (const std::exception& error) {
            if (infra::workerCancelled(context, error)) {
                co_return;
            }
            observability_.incrementCounter("iot_engine_metrics_collection_failures_total");
            LOG_ERROR << "metrics collection failed: " << error.what();
            queues_.earliestSample = Clock::now() + 1s;
            deadline = queues_.earliestSample;
        }
    }
}

ruvia::task<void> OutboxRuntime::prune(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    infra::WorkSignal::Waiter work(queues_.retention, context.worker());
    Deadline deadline;
    while (co_await work.next(stop, deadline)) {
        if (!policy_.retentionDays) {
            continue;
        }
        try {
            deadline = co_await cleanup(context);
        } catch (const std::exception& error) {
            if (infra::workerCancelled(context, error)) {
                co_return;
            }
            observability_.incrementCounter("iot_engine_outbox_cleanup_failures_total");
            LOG_ERROR << "outbox cleanup failed: " << error.what();
            deadline = Clock::now() + 1s;
        }
    }
}

} // namespace service::messaging::outbox
