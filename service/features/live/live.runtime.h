#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/collector/collector.message.h"
#include "service/common/live/live.message.h"
#include "service/common/worker/identity.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/features/live/live.processor.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/worker_task.h"

namespace service::live {

// Shared by Service Workers (with a session pattern) and Collector Workers.
ruvia::task<void> runPubSubMux(
    ruvia::redis_executor redis,
    ruvia::worker_ref worker,
    std::shared_ptr<LiveHub> hub,
    std::vector<std::string> staticChannels,
    std::optional<std::string> sessionPattern,
    std::function<void()> onInitialReady,
    ruvia::stop_token stop
);

// Owns the Worker's single multiplexed Redis Pub/Sub connection (backing SSE,
// auth revocation, outbox wakeups, stream consumers, VPN scheduling, and
// transient GB28181 replies) and the event-driven runtime-config relay for
// Collector Workers (zero blocking Redis connections).
class LiveChangeRuntime final {
  public:
    LiveChangeRuntime(
        std::size_t collectorWorkerCount,
        std::shared_ptr<LiveHub> hub
    ) : collectorWorkerCount_(collectorWorkerCount), hub_(std::move(hub)) {
        if (!hub_) {
            throw std::invalid_argument("live runtime requires a Worker hub");
        }
        if (collectorWorkerCount_ == 0) {
            throw std::invalid_argument("live runtime requires collector workers");
        }
    }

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
        service::utils::joinWorkerTask(stopped_);
        stop_.reset();
    }

    ~LiveChangeRuntime() { stop(); }

  private:
    ruvia::task<void> pumpPubSub(ruvia::web_worker_context& context, std::optional<service::utils::WorkerReady*>& initialReady, ruvia::stop_token stop) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto& scope = identity.channels;
        auto staticChannels = service::message::live::allTopicChannels(scope);
        staticChannels.push_back(service::message::collector::presenceChannel(scope, identity.instanceId));
        const auto outboxChannel = service::message::live::outboxNotifyChannel(scope);
        const auto revokeChannel = service::message::live::authRevokeChannel(scope);
        const auto sessionPattern = service::message::live::sessionChannelPattern(scope);
        staticChannels.push_back(outboxChannel);
        staticChannels.push_back(revokeChannel);
        hub_->configureChannels(revokeChannel, staticChannels);

        return runPubSubMux(
            ruvia::redis(context),
            context.worker(),
            hub_,
            std::move(staticChannels),
            sessionPattern,
            [&initialReady] {
                if (initialReady) {
                    (*initialReady)->set_value();
                    initialReady.reset();
                }
            },
            stop
        );
    }

    ruvia::task<void> relayRuntimeChanges(ruvia::web_worker_context& context, std::string cursor, ruvia::stop_token stop) {
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        service::utils::WorkerWake wake(context.worker());
        const auto channel = service::message::live::channel(identity.channels, service::message::live::topic::kRuntimeConfig);
        const auto watcher = hub_->watch(
            { channel },
            [&wake](std::string_view, std::string_view) {
                wake.notify();
            },
            [&wake](bool ready) {
                if (ready) {
                    wake.notify();
                }
            }
        );
        // Drain once on start in case a change landed between lastEntryId and watcher registration.
        wake.notify();
        while (!stop.stop_requested()) {
            bool failed = false;
            try {
                while (!stop.stop_requested()) {
                    const ruvia::redis_stream_read_view streams[]{ { .stream_ = service::message::live::kChanges, .id_ = cursor } };
                    const auto batches = co_await redis.xread(streams, { .count_ = 256 });
                    if (!batches || batches->empty()) {
                        break;
                    }
                    std::size_t drained = 0;
                    for (const auto& batch : *batches) {
                        for (const auto& change : batch.entries()) {
                            ++drained;
                            const auto fields = change.fields();
                            const auto topic = std::ranges::find_if(fields, [](const auto& field) {
                                return field.key() == service::message::live::kTopicField;
                            });
                            if (topic != fields.end() && topic->value() == service::message::live::topic::kRuntimeConfig) {
                                co_await relayConfiguration(context, change.id(), collectorWorkerCount_);
                            }
                            cursor.assign(change.id());
                        }
                    }
                    if (drained < 256) {
                        break;
                    }
                }
                if (!stop.stop_requested()) {
                    (void)co_await wake.wait({ .stop_token_ = stop });
                }
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_ERROR << "live configuration relay: " << error.what();
                failed = true;
            }
            if (failed) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::seconds(1), stop);
                wake.notify();
            }
        }
    }

    ruvia::task<void> run(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop) {
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        auto cursor = co_await service::utils::redis::lastEntryId(redis, service::message::live::kChanges);
        std::optional<service::utils::WorkerReady*> initialReady{ &ready };
        ruvia::task_group scope(context.worker());
        const ruvia::stop_group childStop({ stop, scope.token() });
        scope.spawn(pumpPubSub(context, initialReady, childStop.token()));
        scope.spawn(relayRuntimeChanges(context, std::move(cursor), childStop.token()));
        co_await scope.join();
    }

    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
    std::size_t collectorWorkerCount_;
    std::shared_ptr<LiveHub> hub_;
};

} // namespace service::live
