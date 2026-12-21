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

#include "service/common/message_envelope.h"
#include "service/common/redis_scope.h"
#include "service/common/worker.h"
#include "service/features/command/command.service.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/worker_task.h"

namespace service::command {

class CommandProcessingRuntime final {
  public:
    CommandProcessingRuntime() = default;
    CommandProcessingRuntime(const CommandProcessingRuntime&) = delete;
    CommandProcessingRuntime& operator=(const CommandProcessingRuntime&) = delete;

    ~CommandProcessingRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker) {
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

    void stop() noexcept {
        if (stop_) {
            stop_->request_stop();
            utils::joinWorkerTask(stopped_);
            stop_.reset();
        }
    }

  private:
    static constexpr std::string_view kGroup = "iot-engine:command-result";

    ruvia::task<void> run(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
        const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        const auto results = message::commandResultStream();
        const std::vector<std::string> streams{ results };
        const std::vector<std::string> extraChannels{
            message::wake::channel(identity.channels, message::wake::kCommandDispatch)
        };
        co_await utils::redis::ensureGroup(redis, results, kGroup);
        bool checkDispatch = true;
        const auto hub = context.template worker_state<std::shared_ptr<service::common::LiveHub>>();
        co_await utils::redis::withConsumerNotifications(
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
                            co_await CommandDispatchService::dispatch(context);
                            const auto delay = co_await CommandDispatchService::nextDispatchDelay(context);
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
                            co_await CommandResultService::project(context, batch.messages);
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

    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
};

} // namespace service::command
