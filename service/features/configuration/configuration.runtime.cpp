#include "service/features/configuration/configuration.runtime.h"

#include "service/common/configuration/configuration.message.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/timestamp.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/utils/consumer_notifications.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"

namespace service::configuration {

void Reconciler::start(ruvia::web_worker_ref worker) {
    if (stopped_) {
        return;
    }
    if (!worker.valid()) {
        throw std::runtime_error("runtime reconciler requires Service and Collector Workers");
    }
    stop_ = std::make_unique<ruvia::stop_source>();
    utils::startWorkerTask(worker, stop_->token(), stopped_, [this](ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
        return run(context, ready, stop);
    });
}

void Reconciler::stop() noexcept {
    if (stop_) {
        stop_->request_stop();
        utils::joinWorkerTask(stopped_);
        stop_.reset();
    }
}

ruvia::task<void> Reconciler::run(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const std::vector<std::string> streams{ message::configuration::runtimeChangesStream() };
    co_await utils::redis::ensureGroup(redis, streams.front(), kGroup);
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    co_await service::utils::withConsumerNotifications(redis, identity.channels, context.worker(), hub, streams, kGroup, stop, [&](service::utils::WorkerWake& notifications) -> ruvia::task<void> {
        auto cleanupAt = co_await ConfigurationProcessor::retireSnapshots(context);
        ready.set_value();
        const auto consumer = identity.instanceId + ":service-" + std::to_string(identity.index);
        bool recovering = true;
        while (!stop.stop_requested()) {
            bool failed = false;
            try {
                if (cleanupAt && message::utcNowMilliseconds() >= *cleanupAt) {
                    cleanupAt = co_await ConfigurationProcessor::retireSnapshots(context);
                }
                const auto wakeAt = cleanupAt
                    ? std::optional(ruvia::deadline_after(std::chrono::milliseconds(*cleanupAt - message::utcNowMilliseconds())))
                    : std::nullopt;
                const auto replaying = recovering;
                auto batches = co_await utils::redis::consumeGroup(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, streams, kGroup, consumer, recovering, notifications, stop, wakeAt, kBatchSize);
                if (batches.empty()) {
                    continue;
                }
                if (!replaying) {
                    (void)co_await ruvia::sleep_for(context.worker(), kCoalesceWindow, stop);
                }
                std::size_t messageCount = 0;
                for (const auto& batch : batches) {
                    messageCount += batch.messages.size();
                }
                while (!replaying && messageCount < kCoalesceLimit && !stop.stop_requested()) {
                    auto next = co_await utils::redis::consumeGroup(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, streams, kGroup, consumer, recovering, notifications, stop, std::chrono::steady_clock::now(), std::min(kBatchSize, kCoalesceLimit - messageCount), std::chrono::minutes(1), true);
                    if (next.empty()) {
                        break;
                    }
                    for (auto& batch : next) {
                        messageCount += batch.messages.size();
                        batches.push_back(std::move(batch));
                    }
                }
                std::vector<message::StreamMessage> received;
                received.reserve(messageCount);
                for (const auto& batch : batches) {
                    received.insert(received.end(), batch.messages.begin(), batch.messages.end());
                }
                if (co_await ConfigurationProcessor::applyRuntimeChanges(context, kGroup, received)) {
                    cleanupAt = co_await ConfigurationProcessor::retireSnapshots(context);
                }
                for (const auto& batch : batches) {
                    co_await utils::redis::acknowledgeAndDeleteMany(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, batch.stream, kGroup, batch.messages);
                }
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_ERROR << "runtime reconciliation failed: " << error.what();
                recovering = true;
                failed = true;
            }
            if (failed) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
            }
        }
    });
}

} // namespace service::configuration
