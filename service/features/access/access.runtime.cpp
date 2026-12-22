#include "service/features/access/access.runtime.h"

#include "service/common/live/live.port.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/features/access/access.processor.h"
#include "service/features/access/access.transport.h"
#include "service/utils/consumer_notifications.h"
#include "service/utils/crypto.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/mqtt.h"
#include "service/utils/redis.h"
#include "service/utils/text.h"

namespace service::access {

void DeliveryRuntime::start(ruvia::web_worker_ref worker) {
    if (stopped_) {
        return;
    }
    if (!worker.valid()) {
        throw std::runtime_error("access webhook runtime requires valid Service Workers");
    }
    stop_ = std::make_unique<ruvia::stop_source>();
    utils::startWorkerTask(worker, stop_->token(), stopped_, [this](ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
        return run(context, ready, stop);
    });
}

void DeliveryRuntime::stop() noexcept {
    if (stop_) {
        stop_->request_stop();
        utils::joinWorkerTask(stopped_);
        stop_.reset();
    }
}

ruvia::task<void> DeliveryRuntime::run(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto index = identity.index;
    const auto redis = ruvia::redis(context).with_options({ .stop_token_ = stop });
    std::map<std::string, StreamKind, std::less<>> streamKinds;
    streamKinds.emplace(
        service::message::access::stream::catalogChanges(index),
        StreamKind::Catalog
    );
    streamKinds.emplace(service::message::access::stream::sessionChanges(), StreamKind::Session);
    streamKinds.emplace(service::message::access::stream::deliveryResult(), StreamKind::DeliveryResult);
    streamKinds.emplace(service::message::access::stream::audit(), StreamKind::Audit);
    streamKinds.emplace(service::message::access::stream::event(), StreamKind::Event);
    std::vector<std::string> streams;
    streams.reserve(streamKinds.size());
    for (const auto& [streamName, kind] : streamKinds) {
        (void)kind;
        co_await utils::redis::ensureGroup(redis, streamName, kGroup);
        streams.push_back(streamName);
    }
    const auto& hub = context.worker_state<std::shared_ptr<service::common::LivePort>>();
    const std::array retryChannels{ message::access::retryDeadlineChannel(identity.channels) };
    bool retryChanged = false;
    co_await service::utils::withConsumerNotifications(redis, identity.channels, context.worker(), hub, streams, kGroup, stop, [&](service::utils::WorkerWake& notifications) -> ruvia::task<void> {
        DeliveryClient http(context.worker());
        co_await session::ensure(context);
        auto loadedCatalogRevision = (co_await redis.get(service::message::access::session::kCatalogRevisionKey)).value_or(std::string{});
        auto boundDevices = co_await delivery::loadBoundDevices(context);
        ready.set_value();
        bool recovering = true;
        const auto consumer = identity.instanceId + ":service-" + std::to_string(index);
        const auto catalogReceiptConsumer =
            std::string(kGroup) + ":catalog:" + std::to_string(index);
        const auto sessionReceiptConsumer = std::string(kGroup) + ":session";
        // 订阅确认、重连和队首变化均会置位。先摘标记再读，挂起期间的通知留到下一轮。
        RetryDeadline retryAt;
        while (!stop.stop_requested()) {
            if (std::exchange(retryChanged, false) || (retryAt && *retryAt <= std::chrono::steady_clock::now())) {
                try {
                    retryAt = co_await runDueRetries(context, http, stop);
                } catch (const std::exception& error) {
                    if (stop.stop_requested()) {
                        break;
                    }
                    LOG_WARN << "open access delivery retry failed: " << error.what();
                    retryAt = ruvia::deadline_after(delivery::DeliveryProcessor::kRetryInitialDelay);
                }
            }
            // 即使重试积压，也让新事件和结果每轮都有消费机会。
            std::vector<utils::redis::StreamBatch> batches;
            bool readFailed = false;
            try {
                batches = co_await utils::redis::consumeGroup(redis, identity.channels, streams, kGroup, consumer, recovering, notifications, stop, retryAt, kBatchSize, std::chrono::minutes(1), false, std::nullopt, &retryChanged);
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_WARN << "open webhook stream read failed: " << error.what();
                recovering = true;
                readFailed = true;
            }
            if (readFailed) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::milliseconds(250), stop);
                continue;
            }
            if (batches.empty()) {
                continue;
            }
            bool failed = false;
            try {
                std::vector<message::StreamMessage> sessionMessages;
                for (const auto& batch : batches) {
                    const auto kind = streamKinds.at(batch.stream);
                    if (kind != StreamKind::Session) {
                        continue;
                    }
                    sessionMessages.insert(sessionMessages.end(), batch.messages.begin(), batch.messages.end());
                }
                co_await session::applyChanges(context, sessionReceiptConsumer, sessionMessages);

                std::vector<message::StreamMessage> catalogMessages;
                bool hasEvents = false;
                for (const auto& batch : batches) {
                    const auto kind = streamKinds.at(batch.stream);
                    hasEvents = hasEvents || kind == StreamKind::Event;
                    if (kind != StreamKind::Catalog) {
                        continue;
                    }
                    catalogMessages.insert(catalogMessages.end(), batch.messages.begin(), batch.messages.end());
                }
                bool catalogStale = !catalogMessages.empty();
                std::string latestRevision = loadedCatalogRevision;
                if (!catalogStale && hasEvents) {
                    latestRevision = (co_await redis.get(service::message::access::session::kCatalogRevisionKey)).value_or(std::string{});
                    catalogStale = latestRevision != loadedCatalogRevision;
                } else if (catalogStale) {
                    latestRevision = (co_await redis.get(service::message::access::session::kCatalogRevisionKey)).value_or(std::string{});
                }
                if (catalogStale) {
                    boundDevices = co_await delivery::reloadCatalog(context, catalogReceiptConsumer, catalogMessages);
                    loadedCatalogRevision = std::move(latestRevision);
                }
                for (const auto& batch : batches) {
                    const auto kind = streamKinds.at(batch.stream);
                    if (kind != StreamKind::Catalog &&
                        kind != StreamKind::Session) {
                        continue;
                    }
                    co_await utils::redis::acknowledgeAndDeleteMany(
                        redis,
                        context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                        batch.stream,
                        kGroup,
                        batch.messages
                    );
                }
                for (const auto& batch : batches) {
                    if (streamKinds.at(batch.stream) != StreamKind::DeliveryResult) {
                        continue;
                    }
                    try {
                        co_await delivery::persistResults(context, batch.messages);
                        co_await utils::redis::acknowledgeAndDeleteMany(
                            redis,
                            context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                            batch.stream,
                            kGroup,
                            batch.messages
                        );
                    } catch (const std::exception& error) {
                        if (stop.stop_requested()) {
                            throw;
                        }
                        LOG_WARN << "open access delivery result persistence failed: " << error.what();
                        recovering = true;
                        failed = true;
                    }
                }
                for (const auto& batch : batches) {
                    if (streamKinds.at(batch.stream) != StreamKind::Audit) {
                        continue;
                    }
                    try {
                        co_await delivery::persistAudits(context, batch.messages);
                        co_await utils::redis::acknowledgeAndDeleteMany(
                            redis,
                            context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
                            batch.stream,
                            kGroup,
                            batch.messages
                        );
                    } catch (const std::exception& error) {
                        if (stop.stop_requested()) {
                            throw;
                        }
                        LOG_WARN << "open access audit persistence failed: " << error.what();
                        recovering = true;
                        failed = true;
                    }
                }
                for (const auto& batch : batches) {
                    if (streamKinds.at(batch.stream) == StreamKind::Event) {
                        co_await deliverEvents(context, batch.stream, batch.messages, boundDevices, http, stop);
                    }
                }
            } catch (const std::exception& error) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_WARN << "open webhook dispatch failed: " << error.what();
                recovering = true;
                failed = true;
            }
            if (failed) {
                (void)co_await ruvia::sleep_for(context.worker(), std::chrono::seconds(5), stop);
            }
        }
    },
                                                       retryChannels,
                                                       &retryChanged);
}

ruvia::task<void> DeliveryRuntime::deliverCaptured(
    ruvia::web_worker_context& context,
    const message::StreamMessage& message,
    const Catalog& catalog,
    const std::unordered_map<std::string, std::string>& realtimeMap,
    DeliveryClient& http,
    DeliveryAttempt& attempt,
    ruvia::stop_token stop
) {
    try {
        co_await deliver(context, message, catalog, realtimeMap, http, stop);
        if (stop.stop_requested()) {
            throw std::runtime_error("webhook delivery cancelled");
        }
        attempt.succeeded = true;
    } catch (const std::exception& error) {
        attempt.error = error.what();
    } catch (...) {
        attempt.error = "unknown webhook delivery failure";
    }
}

ruvia::task<void> DeliveryRuntime::deliverEvents(
    ruvia::web_worker_context& context,
    std::string_view sourceStream,
    const std::vector<message::StreamMessage>& messages,
    const delivery::BoundDevices& boundDevices,
    DeliveryClient& http,
    ruvia::stop_token stop
) {
    std::vector<message::StreamMessage> completed;
    completed.reserve(messages.size());
    std::map<std::string_view, DeviceEventQueue> queues;
    for (std::size_t index = 0; index < messages.size(); ++index) {
        const auto& event = messages[index];
        const auto deviceId = event.get("device_id");
        if (!boundDevices.contains(deviceId) || !message::supportedEvent(event.get("event_type"))) {
            completed.push_back(event);
            continue;
        }
        queues[deviceId].indexes.push_back(index);
    }
    std::vector<std::string_view> deviceIds;
    std::vector<std::string> realtimeDeviceIds;
    deviceIds.reserve(queues.size());
    for (const auto& [id, queue] : queues) {
        deviceIds.push_back(id);
        if (std::ranges::any_of(queue.indexes, [&messages](std::size_t index) {
                return messages[index].get("event_type") == "device.data.reported";
            })) {
            realtimeDeviceIds.emplace_back(id);
        }
    }
    const auto catalog = co_await delivery::loadCatalog(context, deviceIds);
    const auto realtimeMap =
        co_await delivery::DeliveryProcessor::loadRealtimeDataBatch(context, realtimeDeviceIds, catalog);
    std::string firstError;
    while (!stop.stop_requested()) {
        std::vector<DeviceEventQueue*> selected;
        selected.reserve(kEventConcurrency);
        for (auto& [deviceId, queue] : queues) {
            (void)deviceId;
            if (!queue.blocked && queue.next < queue.indexes.size()) {
                selected.push_back(&queue);
            }
            if (selected.size() == kEventConcurrency) {
                break;
            }
        }
        if (selected.empty()) {
            break;
        }

        std::vector<DeliveryAttempt> attempts(selected.size());
        ruvia::task_group scope(context.worker());
        const ruvia::stop_group batchStop{ stop, scope.token() };
        std::exception_ptr failure;
        try {
            for (std::size_t index = 0; index < selected.size(); ++index) {
                const auto messageIndex = selected[index]->indexes[selected[index]->next];
                scope.spawn(deliverCaptured(context, messages[messageIndex], catalog, realtimeMap, http, attempts[index], batchStop.token()));
            }
        } catch (...) {
            failure = std::current_exception();
            scope.request_stop();
        }
        try {
            co_await scope.join();
        } catch (...) {
            if (!failure) {
                failure = std::current_exception();
            }
        }
        if (failure) {
            std::rethrow_exception(failure);
        }
        for (std::size_t index = 0; index < selected.size(); ++index) {
            auto& queue = *selected[index];
            const auto messageIndex = queue.indexes[queue.next];
            if (attempts[index].succeeded) {
                completed.push_back(messages[messageIndex]);
                ++queue.next;
            } else {
                queue.blocked = true;
                if (firstError.empty()) {
                    firstError = std::move(attempts[index].error);
                }
            }
        }
    }
    if (!completed.empty()) {
        co_await utils::redis::acknowledgeAndDeleteMany(
            ruvia::redis(context),
            context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
            sourceStream,
            kGroup,
            completed
        );
    }
    if (!firstError.empty()) {
        throw std::runtime_error(firstError);
    }
}

ruvia::task<void> DeliveryRuntime::deliver(
    ruvia::web_worker_context& context,
    const message::StreamMessage& message,
    const Catalog& catalog,
    const std::unordered_map<std::string, std::string>& realtimeMap,
    DeliveryClient& http,
    ruvia::stop_token stop
) {
    const auto eventType = message.get("event_type");
    const auto deviceId = message.get("device_id");
    const auto device = catalog.find(deviceId);
    if (device == catalog.end()) {
        co_return;
    }
    const auto targetEntry = device->second.targets.find(eventType);
    if (targetEntry == device->second.targets.end()) {
        co_return;
    }
    const auto delivery = co_await delivery::DeliveryProcessor::buildDelivery(context, message, device->second, &realtimeMap);
    const auto targets = co_await delivery::DeliveryProcessor::initialTargets(context, delivery, targetEntry->second);
    for (std::size_t offset = 0; offset < targets.size() && !stop.stop_requested(); offset += kTargetConcurrency) {
        const auto end = std::min(targets.size(), offset + kTargetConcurrency);
        ruvia::task_group scope(context.worker());
        const ruvia::stop_group batchStop{ stop, scope.token() };
        std::exception_ptr failure;
        try {
            for (auto index = offset; index < end; ++index) {
                scope.spawn(attemptTarget(context, http, *targets[index], delivery, batchStop.token()));
            }
        } catch (...) {
            failure = std::current_exception();
            scope.request_stop();
        }
        try {
            co_await scope.join();
        } catch (...) {
            if (!failure) {
                failure = std::current_exception();
            }
        }
        if (failure) {
            std::rethrow_exception(failure);
        }
    }
}

void DeliveryRuntime::requireRunning(const ruvia::stop_token& stop) {
    if (stop.stop_requested()) {
        throw std::runtime_error("open access delivery cancelled");
    }
}

ruvia::task<void> DeliveryRuntime::attemptTarget(ruvia::web_worker_context& context, DeliveryClient& http, const Target& target, const Delivery& delivery, ruvia::stop_token stop, std::string_view token, std::int64_t previousAttempts) {
    requireRunning(stop);
    if (target.expiresAtMs != 0 && target.expiresAtMs <= service::message::utcNowMilliseconds()) {
        co_return;
    }
    DeliveryResponse response;
    bool success = false;
    if (target.mqtt) {
        service::utils::mqtt::BrokerAddress broker;
        bool invalidTarget = false;
        try {
            broker = service::utils::mqtt::parseBroker(target.url);
        } catch (const std::exception& error) {
            invalidTarget = true;
            response.error = error.what();
        }
        if (!invalidTarget) {
            const auto clientId = "iot-" + service::utils::sha256Hex(target.id + delivery.id).substr(0, 19);
            const auto topic = delivery::openMqttTopic(delivery.deviceId);
            try {
                response = co_await http.publishMqtt(broker, clientId, target.mqtt->username, target.mqtt->password, topic, delivery.body, std::chrono::seconds(target.timeout), stop);
            } catch (const std::exception& error) {
                response.error = error.what();
            }
            requireRunning(stop);
        }
        success = response.error.empty();
    } else {
        WebhookUrl parsedUrl;
        std::string requestWire;
        bool invalidTarget = false;
        try {
            auto headers = parseHeaders(target.headers);
            headers.emplace_back("X-IOT-Event", delivery.eventType);
            headers.emplace_back("X-IOT-Timestamp", service::common::utcTimestampNow());
            headers.emplace_back("X-IOT-Delivery", delivery.id);
            if (!target.secret.empty()) {
                headers.emplace_back("X-IOT-Signature", "sha256=" + service::utils::hmacSha256Hex(target.secret, delivery.body));
            }
            parsedUrl = parseWebhookUrl(target.url);
            requestWire = DeliveryClient::request(parsedUrl, delivery.body, headers);
        } catch (const std::exception& error) {
            invalidTarget = true;
            response.error = error.what();
        }
        if (!invalidTarget) {
            try {
                response = co_await http.post(parsedUrl, requestWire, std::chrono::seconds(target.timeout), target.skipTlsVerify, stop);
            } catch (const std::exception& error) {
                response.error = error.what();
            }
            requireRunning(stop);
        }
        success = response.error.empty() && response.status >= 200 && response.status < 300;
        if (!success && response.error.empty()) {
            response.error =
                "HTTP " + std::to_string(response.status) + " " + service::utils::sanitize(response.body, 500);
        }
    }
    co_await delivery::DeliveryProcessor::enqueueResult(context, target, delivery, response, success, token, previousAttempts);
}

ruvia::task<DeliveryRuntime::RetryDeadline> DeliveryRuntime::runDueRetries(
    ruvia::web_worker_context& context,
    DeliveryClient& http,
    ruvia::stop_token stop
) {
    const auto claim = co_await delivery::DeliveryProcessor::claimRetries(context);
    if (claim.records.empty()) {
        if (claim.wait) {
            co_return ruvia::deadline_after(*claim.wait);
        }
        co_return std::nullopt;
    }
    std::vector<std::string_view> deviceIds;
    std::vector<std::string_view> targetIds;
    deviceIds.reserve(claim.records.size());
    targetIds.reserve(claim.records.size());
    for (const auto& record : claim.records) {
        deviceIds.push_back(record.delivery.deviceId);
        targetIds.push_back(record.targetId);
    }
    const auto catalog = co_await delivery::loadCatalog(context, deviceIds, targetIds);
    ruvia::task_group scope(context.worker());
    const ruvia::stop_group retryStop{ stop, scope.token() };
    std::exception_ptr failure;
    try {
        for (const auto& record : claim.records) {
            scope.spawn(retryTarget(context, catalog, http, record, claim.token, retryStop.token()));
        }
    } catch (...) {
        failure = std::current_exception();
        scope.request_stop();
    }
    try {
        co_await scope.join();
    } catch (...) {
        if (!failure) {
            failure = std::current_exception();
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_return std::chrono::steady_clock::now();
}

ruvia::task<void> DeliveryRuntime::retryTarget(
    ruvia::web_worker_context& context,
    const Catalog& catalog,
    DeliveryClient& http,
    const delivery::DeliveryRetryRecord& record,
    std::string_view token,
    ruvia::stop_token stop
) {
    const auto* target = currentTarget(catalog, record);
    if (co_await delivery::DeliveryProcessor::prepareRetry(context, record, token, target != nullptr)) {
        co_await attemptTarget(context, http, *target, record.delivery, stop, token, record.attempts);
    }
}

const DeliveryRuntime::Target* DeliveryRuntime::currentTarget(const Catalog& catalog, const delivery::DeliveryRetryRecord& record) {
    const auto device = catalog.find(record.delivery.deviceId);
    if (device == catalog.end()) {
        return nullptr;
    }
    const auto targets = device->second.targets.find(record.delivery.eventType);
    if (targets == device->second.targets.end()) {
        return nullptr;
    }
    for (const auto& target : targets->second) {
        // 原有待办不含 access_key_id，仍需通过当前设备和事件授权；新待办不可跨 Key 转移。
        if (target.id == record.targetId && (record.accessKeyId.empty() || target.accessKeyId == record.accessKeyId)) {
            return &target;
        }
    }
    return nullptr;
}

std::vector<std::pair<std::string, std::string>> DeliveryRuntime::parseHeaders(std::string_view json) {
    std::vector<std::pair<std::string, std::string>> result;
    const auto parsedObject = ruvia::json_value::parse(json);
    if (!parsedObject.has_value()) {
        throw std::invalid_argument("invalid webhook headers");
    }
    const auto& object = parsedObject.value();
    if (!object.is_object()) {
        return result;
    }
    (void)object.for_each_field(
        [&](std::string_view name, const ruvia::json_value&) {
            const auto value = object.get<ruvia::model_string>(name).take_value();
            if (value) {
                validateWebhookHeader(name, value->view(), true);
                result.emplace_back(name, value->view());
            }
            return true;
        }
    );
    return result;
}

} // namespace service::access
