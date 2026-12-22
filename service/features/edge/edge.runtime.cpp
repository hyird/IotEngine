#include "service/features/edge/edge.runtime.h"

#include "service/common/live/live.port.h"
#include "service/features/edge/edge.processor.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/stream.protocol.h"
#include "service/utils/consumer_notifications.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"

namespace service::edge {

void DispatcherRuntime::start(ruvia::web_worker_ref worker) {
    if (stopped_) {
        return;
    }
    if (!worker.valid()) {
        throw std::runtime_error("edge dispatcher requires service workers");
    }
    stop_ = std::make_unique<ruvia::stop_source>();
    try {
        utils::startWorkerTask(worker, stop_->token(), stopped_, [this](ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
            return run(context, ready, stop);
        });
        utils::startWorkerTask(worker, stop_->token(), leasesStopped_, [this](ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
            return expireSessions(context, ready, stop);
        });
    } catch (...) {
        stop();
        throw;
    }
}

void DispatcherRuntime::stop() noexcept {
    if (stop_) {
        stop_->request_stop();
        utils::joinWorkerTask(stopped_);
        utils::joinWorkerTask(leasesStopped_);
        stop_.reset();
    }
}

ruvia::task<void> DispatcherRuntime::expireSessions(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
    ready.set_value();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    while (!stop.stop_requested()) {
        std::chrono::milliseconds wait;
        try {
            wait = co_await session_state::expireDueSessions(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels);
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_ERROR << "edge session deadline: " << error.what();
            wait = std::chrono::seconds(1);
        }
        if (wait.count() > 0) {
            (void)co_await ruvia::sleep_for(context.worker(), wait, stop);
        }
    }
}

ruvia::task<void> DispatcherRuntime::run(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    auto& dispatcher = context.worker_state<SessionDispatcher>();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const std::vector<std::string> streams{ service::edge::dispatch::stream(identity.index, identity.instanceId) };
    const std::vector<std::string> extraChannels{
        message::wake::channel(identity.channels, message::wake::kEdgeIoDeadline)
    };
    const auto consumer = "service-edge-dispatcher-" + std::to_string(identity.index);
    co_await utils::redis::ensureGroup(redis, streams.front(), service::edge::dispatch::kGroup);
    dispatcher.activate(identity.index);

    struct SessionCleanup final {
        SessionDispatcher& dispatcher;

        ~SessionCleanup() { dispatcher.clear(); }
    } cleanup{ dispatcher };

    bool checkExpiry = true;
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    co_await service::utils::withConsumerNotifications(
        redis,
        identity.channels,
        context.worker(),
        hub,
        streams,
        service::edge::dispatch::kGroup,
        stop,
        [&](service::utils::WorkerWake& notifications) -> ruvia::task<void> {
            ready.set_value();
            bool recovering = true;
            std::optional<std::chrono::steady_clock::time_point> expiresAt;
            while (!stop.stop_requested()) {
                bool failed = false;
                try {
                    if (checkExpiry || (expiresAt && std::chrono::steady_clock::now() >= *expiresAt)) {
                        checkExpiry = false;
                        const auto delay = co_await EdgeControlProcessor::expirePendingIo(context);
                        expiresAt = delay ? std::optional(ruvia::deadline_after(std::max(std::chrono::milliseconds(1), *delay))) : std::nullopt;
                    }
                    auto batches = co_await utils::redis::consumeGroup(
                        redis,
                        identity.channels,
                        streams,
                        service::edge::dispatch::kGroup,
                        consumer,
                        recovering,
                        notifications,
                        stop,
                        expiresAt,
                        256,
                        std::chrono::minutes(1),
                        false,
                        std::nullopt,
                        &checkExpiry
                    );
                    for (const auto& batch : batches) {
                        for (const auto& item : batch.messages) {
                            const auto event = service::edge::dispatch::eventFrom(item);
                            if (event.kind == service::edge::dispatch::kNodeKind &&
                                !event.nodeId.empty() && !dispatcher.deliver(event.nodeId)) {
                                throw std::runtime_error("edge session wake failed");
                            }
                            co_await utils::redis::acknowledgeAndDelete(redis, identity.channels, batch.stream, service::edge::dispatch::kGroup, item.id);
                        }
                    }
                } catch (const std::exception& error) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    LOG_ERROR << "edge dispatch failed: " << error.what();
                    recovering = true;
                    checkExpiry = true;
                    failed = true;
                }
                if (failed) {
                    (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
                }
            }
        },
        extraChannels,
        &checkExpiry
    );
}

} // namespace service::edge
