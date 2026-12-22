#include "service/features/telemetry/telemetry.runtime.h"

#include "service/common/live/live.port.h"
#include "service/utils/consumer_notifications.h"
#include "service/utils/redis.h"

namespace service::telemetry {

void PersistenceRuntime::start(ruvia::web_worker_ref worker) {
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

void PersistenceRuntime::stop() noexcept {
    if (!stop_) {
        return;
    }
    stop_->request_stop();
    for (auto& completion : stopped_) {
        utils::joinWorkerTask(completion);
    }
    stop_.reset();
}

ruvia::task<void> PersistenceRuntime::consume(ruvia::web_worker_context& context, const Route& route, utils::WorkerReady& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    const auto group = std::string(kGroup) + ":" + std::string(route.name);
    const auto consumer = identity.instanceId + ":service-" + std::to_string(identity.index);
    const std::vector<std::string> streams{ consumerStream(route.consumer) };
    co_await utils::redis::ensureGroup(redis, streams.front(), group);
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    co_await service::utils::withConsumerNotifications(redis, identity.channels, context.worker(), hub, streams, group, stop, [&](service::utils::WorkerWake& notifications) -> ruvia::task<void> {
        ready.set_value();
        bool recovering = true;
        while (!stop.stop_requested()) {
            bool failed = false;
            try {
                auto batches = co_await utils::redis::consumeGroup(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, streams, group, consumer, recovering, notifications, stop);
                for (const auto& batch : batches) {
                    co_await TelemetryProcessor::apply(context, route.consumer, batch.messages);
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

ruvia::task<void> PersistenceRuntime::maintainFreshness(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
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
    auto deadline = co_await TelemetryProcessor::retireExpiredFreshness(redis, identity.channels);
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
                deadline = co_await TelemetryProcessor::retireExpiredFreshness(redis, identity.channels);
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

} // namespace service::telemetry
