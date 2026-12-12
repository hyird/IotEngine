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

#include <ruvia/stop_token.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/live_hub.h"
#include "service/common/worker.h"
#include "service/features/messaging/messaging.service.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/worker_task.h"

namespace service::messaging::outbox {

// Runs per Service Worker:
// - Every Worker maintains its own WorkerSnapshotEntity health lease in Redis.
// - Exactly one instance+Worker holds the Redis outbox coordinator lease at a
//   time and dispatches outbox events immediately on LiveHub outbox notifications
//   with a bounded safety check while active.
class OutboxRuntime final : private OutboxService {
  public:
    OutboxRuntime(
        observability::RuntimeDiagnostics& observability,
        std::size_t collectorWorkerCount,
        std::size_t serviceWorkerCount,
        Policy policy = {},
        std::shared_ptr<service::common::LiveHub> hub = {}
    ) : OutboxService(observability, collectorWorkerCount, serviceWorkerCount, policy),
        hub_(std::move(hub)) {}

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
        if (hub_) {
            hub_->setOutboxNotify({});
        }
        if (wakeSource_) {
            wakeSource_->request_stop();
        }
        if (stopSource_) {
            stopSource_->request_stop();
            service::utils::joinWorkerTask(stopped_);
        }
        wakeSource_.reset();
        stopSource_.reset();
    }

  private:
    using Clock = std::chrono::steady_clock;

    void wake() noexcept {
        if (!running_.load(std::memory_order_acquire)) {
            return;
        }
        dispatchRequested_ = true;
        if (wakeSource_) {
            wakeSource_->request_stop();
        }
    }

    ruvia::task<void> run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const std::string holderId = identity.instanceId + ":" + std::to_string(identity.index);
        using service::utils::redis::RedisLeaseSet;
        constexpr std::string_view leaseKey = "iot:coordinator:outbox:lease";
        constexpr auto leaseTtl = std::chrono::seconds(5);
        const auto redis = ruvia::redis(context);
        if (hub_) {
            hub_->setOutboxNotify([this] {
                wake();
            });
        }
        ready.set_value();

        bool isCoordinator = false;
        auto nextLeaseCheck = Clock::now();
        auto nextReceiptCleanup = Clock::now();
        auto nextDiagnostics = Clock::now();
        std::optional<Clock::time_point> nextDispatch = Clock::now();
        std::optional<Clock::time_point> metricsRetry = Clock::now();

        while (!stop.stop_requested()) {
            const auto now = Clock::now();
            if (now >= nextLeaseCheck) {
                bool held = false;
                try {
                    held = isCoordinator && co_await RedisLeaseSet::renewIfOwned(redis, leaseKey, holderId, leaseTtl);
                    if (!held) {
                        held = co_await RedisLeaseSet::acquire(redis, leaseKey, holderId, leaseTtl);
                    }
                } catch (const std::exception& error) {
                    LOG_WARN << "outbox coordinator lease error: " << error.what();
                    held = false;
                }
                const bool changed = held != isCoordinator;
                if (held && !isCoordinator) {
                    nextDispatch = Clock::now();
                    metricsRetry = Clock::now();
                }
                isCoordinator = held;
                observability_.setGauge("iot_engine_outbox_coordinator_active", isCoordinator ? 1 : 0);
                if (changed) {
                    nextDiagnostics = Clock::now();
                }
                nextLeaseCheck = Clock::now() + std::chrono::seconds(2);
            }

            if (isCoordinator) {
                if (std::exchange(dispatchRequested_, false)) {
                    nextDispatch = Clock::now();
                }
                if (policy_.receiptRetentionDays > 0 && Clock::now() >= nextReceiptCleanup) {
                    try {
                        nextReceiptCleanup = co_await cleanupReceipts(context);
                    } catch (const std::exception& error) {
                        observability_.incrementCounter("iot_engine_outbox_receipt_cleanup_failures_total");
                        LOG_ERROR << "outbox receipt cleanup failed: " << error.what();
                        nextReceiptCleanup = Clock::now() + std::chrono::seconds(1);
                    }
                }
                if (nextDispatch && Clock::now() >= *nextDispatch) {
                    try {
                        observability_.incrementCounter("iot_engine_outbox_dispatch_checks_total");
                        const auto dispatched = co_await dispatch(context);
                        nextDispatch = dispatched
                            ? std::optional{ Clock::now() }
                            : co_await nextAvailable(context);
                        metricsRetry = Clock::now();
                    } catch (const std::exception& error) {
                        observability_.incrementCounter("iot_engine_outbox_dispatch_failures_total");
                        LOG_ERROR << "outbox dispatch failed: " << error.what();
                        nextDispatch = Clock::now() + std::chrono::milliseconds(250);
                    }
                }
                if (metricsRetry && Clock::now() >= *metricsRetry) {
                    try {
                        co_await collectMetrics(context);
                        metricsRetry.reset();
                    } catch (const std::exception& error) {
                        observability_.incrementCounter("iot_engine_metrics_collection_failures_total");
                        LOG_ERROR << "metrics collection failed: " << error.what();
                        metricsRetry = Clock::now() + std::chrono::seconds(1);
                    }
                }
                if (const auto age = nextAgeAlert(); age && Clock::now() >= *age) {
                    updateAgeAlert();
                    try {
                        co_await publishDiagnostics(context);
                    } catch (const std::exception& error) {
                        LOG_ERROR << "outbox age alert: " << error.what();
                    }
                }
            } else {
                observability_.setGauge("iot_engine_outbox_coordinator_active", 0);
                dispatchRequested_ = false;
            }

            if (Clock::now() >= nextDiagnostics) {
                try {
                    co_await publishDiagnostics(context);
                } catch (const std::exception& error) {
                    LOG_ERROR << "worker health lease: " << error.what();
                }
                nextDiagnostics = Clock::now() + std::chrono::seconds(5);
            }

            auto deadline = (std::min)(nextLeaseCheck, nextDiagnostics);
            if (isCoordinator) {
                deadline = (std::min)(deadline, Clock::now() + std::chrono::seconds(1));
                if (policy_.receiptRetentionDays > 0) {
                    deadline = (std::min)(deadline, nextReceiptCleanup);
                }
                if (nextDispatch) {
                    deadline = (std::min)(deadline, *nextDispatch);
                }
                if (metricsRetry) {
                    deadline = (std::min)(deadline, *metricsRetry);
                }
                if (const auto age = nextAgeAlert()) {
                    deadline = (std::min)(deadline, *age);
                }
            }
            const auto delay = (std::max)(std::chrono::milliseconds(1),
                                          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()));
            wakeSource_ = std::make_unique<ruvia::stop_source>();
            const ruvia::stop_group sleepStop({ stop, wakeSource_->token() });
            (void)co_await ruvia::sleep_for(context.worker(), delay, sleepStop.token());
            wakeSource_.reset();
        }

        if (hub_) {
            hub_->setOutboxNotify({});
        }
        if (isCoordinator) {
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

    std::shared_ptr<service::common::LiveHub> hub_;
    std::unique_ptr<ruvia::stop_source> wakeSource_;
    std::unique_ptr<ruvia::stop_source> stopSource_;
    std::optional<ruvia::root_task<void>> stopped_;
    std::atomic_bool running_{ false };
    bool dispatchRequested_{ false };
};

} // namespace service::messaging::outbox
