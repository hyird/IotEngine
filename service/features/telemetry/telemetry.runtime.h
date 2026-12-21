#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/message_envelope.h"
#include "service/common/redis_scope.h"
#include "service/common/worker.h"
#include "service/features/telemetry/telemetry.service.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/worker_task.h"

namespace service::telemetry {

class PersistenceRuntime final {
  public:
    PersistenceRuntime() = default;
    PersistenceRuntime(const PersistenceRuntime&) = delete;
    PersistenceRuntime& operator=(const PersistenceRuntime&) = delete;

    ~PersistenceRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker) {
        if (stop_) {
            return;
        }
        stop_ = std::make_unique<ruvia::stop_source>();
        try {
            for (std::size_t index = 0; index < kRoutes.size(); ++index) {
                utils::startWorkerTask(worker, stop_->token(), stopped_[index], [this, index](ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
                    return consume(context, kRoutes[index], ready, stop);
                });
            }
            utils::startWorkerTask(worker, stop_->token(), stopped_.back(), [this](ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
                return maintainFreshness(context, ready, stop);
            });
        } catch (...) {
            this->stop();
            throw;
        }
    }

    void stop() noexcept {
        if (!stop_) {
            return;
        }
        stop_->request_stop();
        for (auto& completion : stopped_) {
            utils::joinWorkerTask(completion);
        }
        stop_.reset();
    }

  private:
    struct Route final {
        Consumer consumer;
        std::string_view name;
    };

    static constexpr std::string_view kGroup = "iot-engine:telemetry-persistence";
    static constexpr std::array<Route, 4> kRoutes{ { { Consumer::Dispatch, "dispatch" }, { Consumer::History, "history" }, { Consumer::Latest, "latest" }, { Consumer::Delivery, "delivery" } } };

    ruvia::task<void> consume(ruvia::web_worker_context& context, const Route& route, utils::WorkerReady& ready, ruvia::stop_token stop) {
        const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        const auto group = std::string(kGroup) + ":" + std::string(route.name);
        const auto consumer = identity.instanceId + ":service-" + std::to_string(identity.index);
        const std::vector<std::string> streams{ consumerStream(route.consumer) };
        co_await utils::redis::ensureGroup(redis, streams.front(), group);
        const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
        co_await service::live::withConsumerNotifications(redis, identity.channels, context.worker(), hub, streams, group, stop, [&](service::utils::WorkerWake& notifications) -> ruvia::task<void> {
            ready.set_value();
            bool recovering = true;
            while (!stop.stop_requested()) {
                bool failed = false;
                try {
                    auto batches = co_await utils::redis::consumeGroup(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, streams, group, consumer, recovering, notifications, stop);
                    for (const auto& batch : batches) {
                        co_await TelemetryService::apply(context, route.consumer, batch.messages);
                        co_await utils::redis::acknowledgeAndDeleteMany(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, batch.stream, group, batch.messages);
                    }
                } catch (const std::exception& error) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    LOG_ERROR << "telemetry " << route.name << " persistence failed: " << error.what();
                    recovering = true;
                    failed = true;
                }
                if (failed) {
                    (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
                }
            }
        });
    }

    ruvia::task<void> maintainFreshness(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
        const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
        utils::WorkerWake wake(context.worker());
        utils::WorkerWake confirmWake(context.worker());
        bool changed = true;
        if (!hub) {
            throw std::runtime_error("telemetry freshness requires the Worker live port");
        }
        const auto watcher = hub->watch(
            { message::wake::channel(identity.channels, message::wake::kFreshness) },
            [&wake, &changed](std::string_view, std::string_view) {
                changed = true;
                wake.notify();
            },
            [&wake, &confirmWake, &changed](bool subscribed) {
                confirmWake.notify();
                if (subscribed) {
                    changed = true;
                    wake.notify();
                }
            }
        );
        while (!watcher->confirmed()) {
            if (stop.stop_requested()) {
                co_return;
            }
            const auto status = co_await confirmWake.wait({ .stop_token_ = stop });
            if (status != ruvia::wait_status::value) {
                co_return;
            }
        }
        changed = false;
        auto deadline = co_await TelemetryService::retireExpiredFreshness(redis, identity.channels);
        ready.set_value();
        while (!stop.stop_requested()) {
            bool failed = false;
            try {
                std::optional<std::int64_t> redisNowMs;
                if (!changed && deadline) {
                    redisNowMs = co_await service::utils::redis::clockMilliseconds(redis);
                }
                if (changed || (deadline && *redisNowMs >= *deadline)) {
                    changed = false;
                    deadline = co_await TelemetryService::retireExpiredFreshness(redis, identity.channels);
                    redisNowMs = deadline ? std::optional(co_await service::utils::redis::clockMilliseconds(redis)) : std::nullopt;
                }
                if (changed) {
                    continue;
                }
                std::optional<std::chrono::milliseconds> timeout;
                if (deadline) {
                    const auto remaining = *deadline - *redisNowMs;
                    if (remaining <= 0) {
                        continue;
                    }
                    timeout = std::chrono::milliseconds(remaining);
                }
                (void)co_await wake.wait({ .timeout_ = timeout, .stop_token_ = stop });
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_ERROR << "telemetry freshness maintenance failed: " << error.what();
                changed = true;
                failed = true;
            }
            if (failed) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
            }
        }
    }

    std::unique_ptr<ruvia::stop_source> stop_;
    std::array<std::optional<ruvia::root_task<void>>, kRoutes.size() + 1> stopped_;
};

} // namespace service::telemetry
