#include "service/features/command/command.runtime.h"

#include "service/common/live/live.port.h"
#include "service/common/messaging/stream.h"
#include "service/features/command/command.processor.h"
#include "service/utils/consumer_notifications.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"

namespace service::command {

void CommandProcessingRuntime::start(ruvia::web_worker_ref worker) {
    if (stopped_) {
        return;
    }
    if (!worker.valid()) {
        throw std::runtime_error("command result runtime requires north and collector workers");
    }
    stop_ = std::make_unique<ruvia::stop_source>();
    utils::startWorkerTask(worker, stop_->token(), stopped_, [this](ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
        return run(context, ready, stop);
    });
}

void CommandProcessingRuntime::stop() noexcept {
    if (stop_) {
        stop_->request_stop();
        utils::joinWorkerTask(stopped_);
        stop_.reset();
    }
}

ruvia::task<void> CommandProcessingRuntime::run(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const auto results = message::commandResultStream();
    const std::vector<std::string> streams{ results };
    const std::vector<std::string> extraChannels{
        message::wake::channel(identity.channels, message::wake::kCommandDispatch)
    };
    co_await utils::redis::ensureGroup(redis, results, kGroup);
    bool checkDispatch = true;
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    co_await service::utils::withConsumerNotifications(
        redis,
        identity.channels,
        context.worker(),
        hub,
        streams,
        kGroup,
        stop,
        [&](service::utils::WorkerWake& notifications) -> ruvia::task<void> {
            ready.set_value();
            const auto consumer = identity.instanceId + ":service-" + std::to_string(identity.index);
            bool recovering = true;
            std::optional<std::chrono::steady_clock::time_point> dispatchAt;
            while (!stop.stop_requested()) {
                bool failed = false;
                try {
                    if (checkDispatch || (dispatchAt && std::chrono::steady_clock::now() >= *dispatchAt)) {
                        checkDispatch = false;
                        co_await CommandDispatchProcessor::dispatch(context);
                        const auto delay = co_await CommandDispatchProcessor::nextDispatchDelay(context);
                        dispatchAt = delay ? std::optional(ruvia::deadline_after(*delay)) : std::nullopt;
                    }
                    auto batches = co_await utils::redis::consumeGroup(
                        redis,
                        identity.channels,
                        streams,
                        kGroup,
                        consumer,
                        recovering,
                        notifications,
                        stop,
                        dispatchAt,
                        256,
                        std::chrono::minutes(1),
                        false,
                        std::nullopt,
                        &checkDispatch
                    );
                    for (const auto& batch : batches) {
                        co_await CommandResultProcessor::project(context, batch.messages);
                        co_await utils::redis::acknowledgeAndDeleteMany(redis, identity.channels, batch.stream, kGroup, batch.messages);
                    }
                } catch (const std::exception& error) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    LOG_ERROR << "command processing failed: " << error.what();
                    recovering = true;
                    checkDispatch = true;
                    failed = true;
                }
                if (failed) {
                    (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
                }
            }
        },
        extraChannels,
        &checkDispatch
    );
}

} // namespace service::command
