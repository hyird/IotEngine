#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/redis_subscription.h>
#include <ruvia/task_group.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/live_hub.h"
#include "service/common/message_collector.h"
#include "service/common/message_live.h"
#include "service/common/worker.h"
#include "service/features/live/live.service.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/worker_task.h"

namespace service::live {

// Owns the Worker's single Redis Pub/Sub connection (multiplexed through LiveHub
// for all SSE, auth revocation, and outbox wakeup channels) and the durable
// runtime-config relay stream for Collector Workers.
class LiveChangeRuntime final {
  public:
    LiveChangeRuntime(
        std::size_t collectorWorkerCount,
        std::shared_ptr<service::common::LiveHub> hub = {}
    ) : collectorWorkerCount_(collectorWorkerCount), hub_(std::move(hub)) {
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
        if (!hub_) {
            if (initialReady) {
                (*initialReady)->set_value();
                initialReady.reset();
            }
            co_return;
        }
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto& scope = identity.channels;
        auto channels = service::message::live::allTopicChannels(scope);
        channels.push_back(service::message::collector::presenceChannel(scope, identity.instanceId));
        const auto outboxChannel = service::message::live::outboxNotifyChannel(scope);
        const auto revokeChannel = service::message::live::authRevokeChannel(scope);
        const auto sessionPattern = service::message::live::sessionChannelPattern(scope);
        channels.push_back(outboxChannel);
        channels.push_back(revokeChannel);
        hub_->configureChannels(outboxChannel, revokeChannel);

        std::vector<std::string_view> channelViews;
        channelViews.reserve(channels.size());
        for (const auto& name : channels) {
            channelViews.emplace_back(name);
        }
        const std::string_view patterns[]{ sessionPattern };

        bool connectedOnce = false;
        while (!stop.stop_requested()) {
            bool interrupted = false;
            try {
                auto subscription = ruvia::redis(context).with_options({ .stop_token_ = stop }).subscription();
                co_await subscription.subscribe(channelViews);
                std::set<std::string_view> confirmed;
                while (confirmed.size() != channelViews.size()) {
                    const auto event = co_await subscription.read();
                    if (!event) {
                        throw std::runtime_error("live hub subscription closed before subscribe confirmation");
                    }
                    if (const auto* conf = event->confirmation(); conf && conf->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed && conf->name()) {
                        confirmed.insert(*conf->name());
                    } else if (const auto* msg = event->message()) {
                        hub_->dispatch(msg->channel(), msg->payload());
                    }
                }
                co_await subscription.psubscribe(patterns);
                bool patternConfirmed = false;
                while (!patternConfirmed) {
                    const auto event = co_await subscription.read();
                    if (!event) {
                        throw std::runtime_error("live hub subscription closed before psubscribe confirmation");
                    }
                    if (const auto* conf = event->confirmation(); conf && conf->kind() == ruvia::redis_pubsub_confirmation_kind::pattern_subscribed && conf->name() && *conf->name() == sessionPattern) {
                        patternConfirmed = true;
                    } else if (const auto* msg = event->message()) {
                        hub_->dispatch(msg->channel(), msg->payload());
                    }
                }
                const bool recovered = connectedOnce;
                connectedOnce = true;
                hub_->onSubscriptionReady(recovered);
                if (initialReady) {
                    (*initialReady)->set_value();
                    initialReady.reset();
                }
                while (const auto event = co_await subscription.read()) {
                    if (const auto* msg = event->message()) {
                        hub_->dispatch(msg->channel(), msg->payload());
                    }
                }
                if (!stop.stop_requested()) {
                    throw std::runtime_error("live hub subscription ended");
                }
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_WARN << "live hub Pub/Sub interrupted: " << error.what();
                hub_->onSubscriptionLost();
                if (initialReady) {
                    (*initialReady)->set_value();
                    initialReady.reset();
                }
                interrupted = true;
            }
            if (interrupted) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(200), stop);
            }
        }
        hub_->onSubscriptionLost();
    }

    ruvia::task<void> relayRuntimeChanges(ruvia::web_worker_context& context, std::string cursor, ruvia::stop_token stop) {
        const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
        while (!stop.stop_requested()) {
            bool failed = false;
            try {
                const ruvia::redis_stream_read_view streams[]{ { .stream_ = service::message::live::kChanges, .id_ = cursor } };
                const auto batches = co_await redis.xread(streams, { .count_ = 256, .block_ = ruvia::redis_block_wait::for_duration(std::chrono::seconds(30)) });
                if (!batches) {
                    continue;
                }
                for (const auto& batch : *batches) {
                    for (const auto& change : batch.entries()) {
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
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_ERROR << "live configuration relay: " << error.what();
                failed = true;
            }
            if (failed) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::seconds(1), stop);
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
    std::shared_ptr<service::common::LiveHub> hub_;
};

} // namespace service::live
