#pragma once

#include <chrono>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/message_edge.h"
#include "service/common/redis_scope.h"
#include "service/common/worker.h"
#include "service/features/edge/edge.service.h"
#include "service/features/edge/session/session.service.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/worker_task.h"

namespace service::edge {

class DispatcherRuntime final {
  public:
    DispatcherRuntime() = default;
    DispatcherRuntime(const DispatcherRuntime&) = delete;
    DispatcherRuntime& operator=(const DispatcherRuntime&) = delete;

    ~DispatcherRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker) {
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

    void stop() noexcept {
        if (stop_) {
            stop_->request_stop();
            utils::joinWorkerTask(stopped_);
            utils::joinWorkerTask(leasesStopped_);
            stop_.reset();
        }
    }

  private:
    ruvia::task<void> expireSessions(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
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

    ruvia::task<void> run(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
        const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
        auto& dispatcher = context.worker_state<SessionDispatcher>();
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        const std::vector<std::string> streams{ message::edge::dispatch::stream(identity.index, identity.instanceId) };
        const std::vector<std::string> extraChannels{
            message::wake::channel(identity.channels, message::wake::kEdgeIoDeadline)
        };
        const auto consumer = "service-edge-dispatcher-" + std::to_string(identity.index);
        co_await utils::redis::ensureGroup(redis, streams.front(), message::edge::dispatch::kGroup);
        dispatcher.activate(identity.index);

        struct SessionCleanup final {
            SessionDispatcher& dispatcher;

            ~SessionCleanup() { dispatcher.clear(); }
        } cleanup{ dispatcher };

        bool checkExpiry = true;
        const auto hub = context.template worker_state<std::shared_ptr<service::common::LiveHub>>();
        co_await utils::redis::withConsumerNotifications(
            redis,
            identity.channels,
            context.worker(),
            hub,
            streams,
            message::edge::dispatch::kGroup,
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
                            const auto delay = co_await EdgeControlService::expirePendingIo(context);
                            expiresAt = delay ? std::optional(ruvia::deadline_after(std::max(std::chrono::milliseconds(1), *delay))) : std::nullopt;
                        }
                        auto batches = co_await utils::redis::consumeGroup(
                            redis,
                            identity.channels,
                            streams,
                            message::edge::dispatch::kGroup,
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
                                const auto event = message::edge::dispatch::eventFrom(item);
                                if (event.kind == message::edge::dispatch::kNodeKind &&
                                    !event.nodeId.empty() && !dispatcher.deliver(event.nodeId)) {
                                    throw std::runtime_error("edge session wake failed");
                                }
                                co_await utils::redis::acknowledgeAndDelete(redis, identity.channels, batch.stream, message::edge::dispatch::kGroup, item.id);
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

    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
    std::optional<ruvia::root_task<void>> leasesStopped_;
};

} // namespace service::edge
