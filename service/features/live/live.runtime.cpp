#include "service/features/live/live.runtime.h"

#include <algorithm>
#include <chrono>
#include <exception>
#include <set>
#include <stdexcept>
#include <utility>

#include <ruvia/redis_subscription.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_timer.h>

#include "service/common/collector/collector.message.h"
#include "service/common/live/live.message.h"
#include "service/common/worker/identity.h"
#include "service/features/live/live.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::live {
namespace {

ruvia::task<void> pumpPubSubControlWrites(
    LiveHub& hub,
    ruvia::redis_subscription& subscription,
    infra::WakeLatch& controlWake,
    std::exception_ptr& writerFailure,
    ruvia::stop_token token
) {
    std::vector<std::string> toSub;
    std::vector<std::string> toUnsub;
    std::vector<std::string_view> views;
    try {
        while (!token.stop_requested()) {
            hub.takePendingControl(toSub, toUnsub);
            if (!toSub.empty()) {
                views.assign(toSub.begin(), toSub.end());
                co_await subscription.subscribe(views);
            }
            if (!toUnsub.empty()) {
                views.assign(toUnsub.begin(), toUnsub.end());
                co_await subscription.unsubscribe(views);
            }
            if (toSub.empty() && toUnsub.empty()) {
                (void)co_await controlWake.wait({ .stop_token_ = token });
            }
        }
    } catch (...) {
        if (!token.stop_requested()) {
            writerFailure = std::current_exception();
        }
        subscription.abort();
    }
}

} // namespace

ruvia::task<void> runPubSubMux(
    ruvia::redis_executor redis,
    ruvia::worker_ref worker,
    std::shared_ptr<LiveHub> hub,
    std::vector<std::string> staticChannels,
    std::optional<std::string> sessionPattern,
    std::function<void()> onInitialReady,
    ruvia::stop_token stop
) {
    const auto notifyInitialReady = [&onInitialReady] {
        if (onInitialReady) {
            std::exchange(onInitialReady, {})();
        }
    };
    bool connectedOnce = false;
    while (!stop.stop_requested()) {
        try {
            auto subscription = redis.with_options({ .stop_token_ = stop }).subscription();
            {
                const auto dynamicChannels = hub->beginConnection();
                std::vector<std::string_view> channels;
                channels.reserve(staticChannels.size() + dynamicChannels.size());
                channels.insert(channels.end(), staticChannels.begin(), staticChannels.end());
                channels.insert(channels.end(), dynamicChannels.begin(), dynamicChannels.end());
                if (!channels.empty()) {
                    co_await subscription.subscribe(channels);
                }
            }
            bool patternConfirmed = !sessionPattern || sessionPattern->empty();
            if (!patternConfirmed) {
                const std::string_view patterns[]{ *sessionPattern };
                co_await subscription.psubscribe(patterns);
            }

            std::set<std::string_view> pendingStatic(staticChannels.begin(), staticChannels.end());
            const auto markReady = [&pendingStatic, &patternConfirmed, &hub, &connectedOnce, &notifyInitialReady] {
                if (!hub->ready() && pendingStatic.empty() && patternConfirmed) {
                    hub->onSubscriptionReady(std::exchange(connectedOnce, true));
                    notifyInitialReady();
                }
            };
            ruvia::task_group writers(worker);
            const ruvia::stop_group writerStop({ stop, writers.token() });
            infra::WakeLatch controlWake(worker);
            std::exception_ptr writerFailure;
            std::exception_ptr readFailure;
            {
                struct ControlGuard final {
                    LiveHub& hub;

                    ~ControlGuard() { hub.setControlNotify({}); }
                } controlGuard{ *hub };

                hub->setControlNotify([&controlWake] {
                    controlWake.notify();
                });
                writers.spawn(pumpPubSubControlWrites(*hub, subscription, controlWake, writerFailure, writerStop.token()));
                try {
                    markReady();
                    while (const auto event = co_await subscription.read()) {
                        if (const auto* conf = event->confirmation()) {
                            if (!conf->name()) {
                                continue;
                            }
                            const auto name = *conf->name();
                            if (conf->kind() == ruvia::redis_pubsub_confirmation_kind::subscribed) {
                                pendingStatic.erase(name);
                                hub->onChannelConfirmed(name);
                                markReady();
                            } else if (conf->kind() == ruvia::redis_pubsub_confirmation_kind::pattern_subscribed && sessionPattern && name == *sessionPattern) {
                                patternConfirmed = true;
                                markReady();
                            } else if (conf->kind() == ruvia::redis_pubsub_confirmation_kind::unsubscribed) {
                                hub->onChannelUnsubscribed(name);
                            }
                        } else if (const auto* msg = event->message()) {
                            hub->dispatch(msg->channel(), msg->payload());
                        }
                    }
                } catch (...) {
                    readFailure = std::current_exception();
                }
            }
            writers.request_stop();
            subscription.abort();
            co_await writers.join();
            if (readFailure) {
                std::rethrow_exception(readFailure);
            }
            if (writerFailure) {
                std::rethrow_exception(writerFailure);
            }
            if (!stop.stop_requested()) {
                throw std::runtime_error("Pub/Sub multiplexer subscription ended");
            }
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_WARN << "Redis Pub/Sub multiplexer interrupted: " << error.what();
            hub->onSubscriptionLost();
            notifyInitialReady();
        }
        if (!stop.stop_requested()) {
            (void)co_await ruvia::sleep_for(worker, std::chrono::milliseconds(200), stop);
        }
    }
    hub->onSubscriptionLost();
}

void LiveChangeRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return run(context, ready, stop);
    });
}

ruvia::task<void> LiveChangeRuntime::pumpPubSub(ruvia::web_worker_context& context, std::optional<service::infra::StartupSignal*>& initialReady, ruvia::stop_token stop) {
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
                (*initialReady)->markReady();
                initialReady.reset();
            }
        },
        stop
    );
}

ruvia::task<void> LiveChangeRuntime::relayRuntimeChanges(ruvia::web_worker_context& context, std::string cursor, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    service::infra::WakeLatch wake(context.worker());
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
                auto batches = co_await redis.xread(streams, { .count_ = 256 });
                if (!batches || batches->empty()) {
                    break;
                }
                std::size_t drained = 0;
                for (auto& batch : *batches) {
                    for (auto& change : std::move(batch).take_entries()) {
                        ++drained;
                        const auto fields = change.fields();
                        const auto topic = std::ranges::find_if(fields, [](const auto& field) {
                            return field.key() == service::message::live::kTopicField;
                        });
                        if (topic != fields.end() && topic->value() == service::message::live::topic::kRuntimeConfig) {
                            co_await relayConfiguration(context, change.id(), collectorWorkerCount_);
                        }
                        cursor = std::move(change).take_id();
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

ruvia::task<void> LiveChangeRuntime::run(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    auto cursor = co_await service::infra::redis::lastEntryId(redis, service::message::live::kChanges);
    std::optional<service::infra::StartupSignal*> initialReady{ &ready };
    ruvia::task_group scope(context.worker());
    const ruvia::stop_group childStop({ stop, scope.token() });
    scope.spawn(pumpPubSub(context, initialReady, childStop.token()));
    scope.spawn(relayRuntimeChanges(context, std::move(cursor), childStop.token()));
    co_await scope.join();
}

} // namespace service::live
