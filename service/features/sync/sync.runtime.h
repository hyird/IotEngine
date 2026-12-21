#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/advisory_lock.h"
#include "service/common/message_collector.h"
#include "service/common/worker.h"
#include "service/features/sync/sync.service.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/startup.h"
#include "service/utils/worker_task.h"

namespace service::sync {

// 每个 Service Worker 以同一消费组认领遥测同步副本；整批处理提交后才确认并删除条目。
class SyncRuntime final {
  public:
    SyncRuntime() = default;
    SyncRuntime(const SyncRuntime&) = delete;
    SyncRuntime& operator=(const SyncRuntime&) = delete;

    ~SyncRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker) {
        if (telemetry_) {
            return;
        }
        if (!worker.valid()) {
            throw std::runtime_error("data sync runtime requires a Service Worker");
        }
        stop_.emplace();
        try {
            service::utils::startWorkerTask(worker, stop_->token(), telemetry_, [this](ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
                return consumeTelemetry(context, ready, stop);
            });
        } catch (...) {
            this->stop();
            throw;
        }
    }

    void stop() noexcept {
        if (stop_) {
            stop_->request_stop();
            service::utils::joinWorkerTask(telemetry_);
            stop_.reset();
        }
    }

  private:
    static constexpr std::string_view kTelemetryGroup{ "iot-engine:telemetry-persistence:sync" };
    static constexpr auto kFailureBackoff = std::chrono::milliseconds(250);

    ruvia::task<void> consumeTelemetry(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto redis = ruvia::redis(context);
        const std::vector<std::string> streams{ std::string(service::message::telemetry::kSyncStream) };
        const auto consumer = identity.instanceId + ":service-" + std::to_string(identity.index);
        co_await service::utils::redis::ensureGroup(redis, streams.front(), kTelemetryGroup);
        co_await service::utils::initializeOnce(
            context,
            service::message::lock::kSyncStartup,
            service::message::sync::startupKey(identity.instanceId),
            [](ruvia::web_worker_context& workerContext) {
                return projection::refresh(workerContext);
            }
        );
        bool recovering = true;
        const auto hub = context.template worker_state<std::shared_ptr<service::common::LiveHub>>();
        co_await service::utils::redis::withConsumerNotifications(
            redis,
            identity.channels,
            context.worker(),
            hub,
            streams,
            kTelemetryGroup,
            stop,
            [&](service::utils::WorkerWake& notifications) -> ruvia::task<void> {
                ready.set_value();
                while (!stop.stop_requested()) {
                    bool failed = false;
                    try {
                        const auto batches = co_await service::utils::redis::consumeGroup(redis, identity.channels, streams, kTelemetryGroup, consumer, recovering, notifications, stop);
                        for (const auto& batch : batches) {
                            if (stop.stop_requested()) {
                                break;
                            }
                            co_await SynchronizationService::synchronize(context, batch.messages, stop);
                            co_await service::utils::redis::acknowledgeAndDeleteMany(redis, identity.channels, batch.stream, kTelemetryGroup, batch.messages);
                        }
                    } catch (const std::exception& error) {
                        if (stop.stop_requested()) {
                            break;
                        }
                        LOG_ERROR << "data sync failed for service worker " << identity.index << ": " << error.what();
                        recovering = true;
                        failed = true;
                    }
                    if (failed) {
                        (void)co_await ruvia::sleep_for(context.worker(), kFailureBackoff, stop);
                    }
                }
            }
        );
    }

    std::optional<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> telemetry_;
};

} // namespace service::sync
