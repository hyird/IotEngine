#include "service/features/open_access/access.runtime.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/worker_timer.h>

#include "service/common/access/access.message.h"
#include "service/common/live/live.port.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/worker/identity.h"
#include "service/features/open_access/access_audit.h"
#include "service/features/open_access/access_control.h"
#include "service/features/open_access/delivery_catalog.h"
#include "service/features/open_access/delivery_results.h"
#include "service/features/open_access/event_dispatcher.h"
#include "service/features/open_access/event_publisher.h"
#include "service/features/open_access/outbound.transport.h"
#include "service/features/open_access/retry_scheduler.h"
#include "service/features/open_access/target_delivery.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/consumer_notifications.h"
#include "service/infra/redis/partition_log.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/wake.h"

namespace service::access {

namespace {
constexpr std::string_view kGroup = "iot-engine:open-webhook";
constexpr std::size_t kBatchSize = 100;

ruvia::task<void> consume(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, bool allowPrivateOutbound, delivery::BoundDevices& boundDevices, std::string& revision) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    namespace stream = message::access::stream;
    const std::array streams{ stream::catalogChanges(identity.index), stream::sessionChanges(), stream::deliveryResult(), stream::audit(), stream::event() };
    const auto& [catalogStream, sessionStream, resultStream, auditStream, eventStream] = streams;
    for (const auto& name : streams) {
        co_await infra::redis::ensureGroup(redis, name, kGroup);
    }
    const auto& hub = context.worker_state<std::shared_ptr<common::LivePort>>();
    const std::array retryChannels{ message::access::retryDeadlineChannel(identity.channels) };
    bool retryChanged = false;
    co_await infra::withConsumerNotifications(redis, identity.channels, context.worker(), hub, streams, kGroup, stop, [&](infra::WakeLatch& notifications) -> ruvia::task<void> {
        OutboundTransport transport(context.worker(), allowPrivateOutbound);
        delivery::TargetDelivery targets(transport);
        delivery::EventDeliveryDispatcher events(targets);
        delivery::DeliveryRetryScheduler retries(targets);
        co_await session::ensure(context);
        revision = (co_await redis.get(message::access::session::kCatalogRevisionKey)).value_or(std::string{});
        boundDevices = co_await delivery::loadBoundDevices(context);
        ready.markReady();
        bool recovering = true;
        const auto consumer = identity.instanceId + ":service-" + std::to_string(identity.index);
        const auto catalogConsumer = std::string(kGroup) + ":catalog:" + std::to_string(identity.index);
        const auto sessionConsumer = std::string(kGroup) + ":session";
        const auto acknowledge = [&](const infra::redis::StreamBatch& batch) {
            return infra::redis::acknowledgeAndDeleteMany(redis, identity.channels, batch.stream, kGroup, batch.messages);
        };
        while (!stop.stop_requested()) {
            // 先摘标记再读，挂起期间的队首通知留到下一轮。
            if (retries.due(std::exchange(retryChanged, false))) {
                try {
                    co_await retries.runDue(context, stop);
                } catch (const std::exception& error) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    LOG_WARN << "open access delivery retry failed: " << error.what();
                }
            }
            std::vector<infra::redis::StreamBatch> batches;
            try {
                batches = co_await infra::redis::consumeGroup(redis, identity.channels, streams, kGroup, consumer, recovering, notifications, stop, retries.deadline(), kBatchSize, std::chrono::minutes(1), false, std::nullopt, &retryChanged);
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_WARN << "open access stream read failed: " << error.what();
                recovering = true;
            }
            if (batches.empty()) {
                if (recovering) {
                    (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
                }
                continue;
            }
            // consumeGroup 每个流至多一批。先同步权限和绑定，再持久化日志，最后投递事件。
            const auto findBatch = [&](std::string_view name) -> infra::redis::StreamBatch* {
                const auto it = std::ranges::find(batches, name, &infra::redis::StreamBatch::stream);
                return it == batches.end() ? nullptr : &*it;
            };
            try {
                const auto* sessions = findBatch(sessionStream);
                const auto* catalog = findBatch(catalogStream);
                auto* incoming = findBatch(eventStream);
                if (sessions) {
                    co_await session::applyChanges(context, sessionConsumer, sessions->messages);
                }
                if (catalog || incoming) {
                    auto latest = (co_await redis.get(message::access::session::kCatalogRevisionKey)).value_or(std::string{});
                    if (catalog || latest != revision) {
                        if (catalog) {
                            boundDevices = co_await delivery::reloadCatalog(context, catalogConsumer, catalog->messages);
                        } else {
                            boundDevices = co_await delivery::loadBoundDevices(context);
                        }
                        revision = std::move(latest);
                    }
                }
                if (sessions) {
                    co_await acknowledge(*sessions);
                }
                if (catalog) {
                    co_await acknowledge(*catalog);
                }
                const std::array logs{ findBatch(resultStream), findBatch(auditStream) };
                for (const auto* batch : logs) {
                    if (!batch) {
                        continue;
                    }
                    try {
                        if (batch->stream == resultStream) {
                            co_await delivery::persistResults(context, batch->messages);
                        } else {
                            co_await AccessAuditor::persist(context, batch->messages);
                        }
                        co_await acknowledge(*batch);
                    } catch (const std::exception& error) {
                        if (stop.stop_requested()) {
                            throw;
                        }
                        LOG_WARN << "open access persistence failed for " << batch->stream << ": " << error.what();
                        recovering = true;
                    }
                }
                if (incoming) {
                    co_await events.dispatch(context, incoming->stream, kGroup, incoming->messages, boundDevices, stop);
                }
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_WARN << "open access dispatch failed: " << error.what();
                recovering = true;
            }
            if (recovering) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::seconds(5), stop);
            }
        }
    },
                                              retryChannels,
                                              &retryChanged);
}
} // namespace

void AccessDeliveryRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t index) {
        if (index == 0) {
            return consume(context, ready, std::move(stop), allowPrivateOutbound_, boundDevices_, revision_);
        }
        return infra::redis::consumePartitions(context, message::telemetry::kJournal, "delivery", ready, stop, [this, &context](const auto& entries) {
            return event::publishTelemetry(context, boundDevices_, revision_, entries);
        });
    });
}

} // namespace service::access
