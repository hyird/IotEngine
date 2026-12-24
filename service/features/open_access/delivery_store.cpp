#include "service/features/open_access/delivery_store.h"

#include <algorithm>
#include <array>
#include <stdexcept>
#include <utility>

#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/utf8.h>

#include "service/common/access/access.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/open_access/device_event_queue.h"
#include "service/features/open_access/mqtt.transport.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/utils/text.h"

namespace service::access::delivery {

namespace {

RUVIA_MODEL(DeliveryLogResponse, RUVIA_OPTIONAL_FIELD(qos, std::int64_t), RUVIA_OPTIONAL_FIELD(acknowledged, bool), RUVIA_OPTIONAL_FIELD(httpStatus, std::int64_t), RUVIA_REQUIRED_FIELD(body, ruvia::model_string), RUVIA_OPTIONAL_FIELD(error, ruvia::model_string));

std::string deliveryLogText(std::string_view text, std::size_t maxBytes) {
    // HTTP 对端可能返回二进制内容；Postgres 文本及 JSONB 不能包含 NUL。
    auto cleaned = service::utils::sanitize(ruvia::utf8_prefix(text, maxBytes), maxBytes);
    std::ranges::replace(cleaned, '\0', ' ');
    return cleaned;
}

// 批内错误使用文本槽，避免客户端把嵌套的 RESP 错误当成整批执行失败。
[[noreturn]] void slotError(std::string_view operation, const ruvia::redis_value& slot) {
    if (slot.is_string()) {
        throw ruvia::redis_error(ruvia::backend_error_code::command_failed, std::string(operation) + ": " + std::string(slot.string()));
    }
    infra::redis::throwReplyError(operation, slot);
}

} // namespace

ruvia::task<void> initialTargets(ruvia::web_worker_context& context, std::span<InitialDelivery> events) {
    // 候选来自 UUID 列。按设备分片，限制一次 Lua 调用的参数大小和阻塞 Redis 的时间。
    constexpr std::size_t limit = 128;

    struct Slot final {
        InitialDelivery* event;
        std::string progress;
        std::string prefix;
        std::string count;
    };

    std::array<Slot, DeviceEventQueue::kConcurrency> slots;
    std::size_t size = 0;
    std::size_t capacity = 1;
    for (auto& event : events) {
        if (event.candidates.empty()) {
            continue;
        }
        const auto& delivery = event.delivery;
        slots[size++] = { &event, deliveryProgressKey(delivery.eventType, delivery.id), DeliveryRetryRecord::retryId(delivery.eventType, delivery.id, {}), {} };
        capacity += 2 + std::min(limit, event.candidates.size());
    }
    if (size == 0) {
        co_return;
    }

    std::array<std::string_view, 1 + DeviceEventQueue::kConcurrency> keys{ DeliveryRetryRecord::kScheduleKey };
    std::vector<std::string_view> args;
    args.reserve(capacity);
    args.push_back(DeliveryRetryRecord::kEntryPrefix);
    static const ruvia::redis_script script(persistence::kInitialTargetsScript);
    while (size != 0) {
        args.resize(1);
        for (std::size_t i = 0; i < size; ++i) {
            auto& slot = slots[i];
            const auto candidates = slot.event->candidates;
            const auto count = std::min(limit, candidates.size());
            slot.count = std::to_string(count);
            keys[i + 1] = slot.progress;
            args.insert(args.end(), { slot.prefix, slot.count });
            for (const auto& target : candidates.first(count)) {
                args.push_back(target->id);
            }
        }
        const auto reply = co_await ruvia::redis(context).eval_script(script, std::span(keys).first(size + 1), args);
        if (!reply.is_array() || reply.array().size() != size) {
            infra::redis::throwReplyError("read initial delivery targets", reply);
        }
        std::size_t remaining = 0;
        for (std::size_t i = 0; i < size; ++i) {
            auto& event = *slots[i].event;
            const auto& row = reply.array()[i];
            try {
                if (!row.is_array()) {
                    slotError("read initial delivery targets", row);
                }
                const auto count = std::min(limit, event.candidates.size());
                if (event.targets.empty()) {
                    event.targets.reserve(row.array().size());
                }
                for (const auto& index : row.array()) {
                    if (!index.is_integer() || index.integer() < 0 || static_cast<std::size_t>(index.integer()) >= count) {
                        infra::redis::throwReplyError("read initial delivery target index", index);
                    }
                    event.targets.push_back(event.candidates[static_cast<std::size_t>(index.integer())].get());
                }
                event.candidates = event.candidates.subspan(count);
                if (!event.candidates.empty()) {
                    if (remaining != i) {
                        slots[remaining] = std::move(slots[i]);
                    }
                    ++remaining;
                }
            } catch (...) {
                event.error = std::current_exception();
            }
        }
        size = remaining;
    }
}

DeliveryResults::DeliveryResults(const message::RedisChannelScope& scope)
    : stream_(message::access::stream::deliveryResult()),
      inputChannel_(message::consumer::inputChannel(scope, stream_)),
      retryChannel_(message::access::retryDeadlineChannel(scope)) {}

ruvia::task<void> DeliveryResults::enqueue(
    ruvia::web_worker_context& context,
    const Target& target,
    const Delivery& delivery,
    const DeliveryResponse& response,
    std::string_view claimToken,
    std::int64_t previousAttempts
) const {
    const bool success = response.error.empty();
    const auto error = deliveryLogText(response.error, 1000);
    const auto status = success ? std::string_view{ "success" } : std::string_view{ "failed" };
    const auto logId = service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>());
    DeliveryLogResponse payload;
    if (target.mqtt) {
        payload.set<"qos">(1).set<"acknowledged">(success);
    } else {
        payload.set<"httpStatus">(response.status);
    }
    payload.set<"body">(deliveryLogText(response.body, 2000));
    if (!error.empty()) {
        payload.set<"error">(error);
    }
    const auto responseJson = ruvia::to_json(payload);
    const auto progressKey = deliveryProgressKey(delivery.eventType, delivery.id);
    const auto retryId = DeliveryRetryRecord::retryId(delivery.eventType, delivery.id, target.id);
    const auto entryKey = DeliveryRetryRecord::entryKey(retryId);
    const auto delay = std::to_string(retryDelay(previousAttempts + 1).count());
    const std::string_view keys[]{
        stream_,
        progressKey,
        inputChannel_,
        DeliveryRetryRecord::kScheduleKey,
        entryKey,
        retryChannel_
    };
    static const auto ttlSeconds = std::to_string(kDeliveryProgressTtlSeconds);
    const auto mqttUrl = target.mqtt ? target.url + "/" + MqttPublisher::topic(delivery.deviceId) : std::string{};
    const auto httpStatus = std::to_string(response.status);
    const auto completedAt = std::to_string(service::message::utcNowMilliseconds());
    const std::string_view arguments[]{
        target.id,
        "100000",
        ttlSeconds,
        success ? "1" : "0",
        retryId,
        claimToken,
        delay,
        delivery.id,
        delivery.occurredAt,
        "log_id",
        logId,
        "access_key_id",
        target.accessKeyId,
        "target_id",
        target.id,
        "target_kind",
        target.kind(),
        "event_type",
        delivery.eventType,
        "status",
        status,
        "target",
        target.mqtt ? mqttUrl : target.url,
        "http_status",
        httpStatus,
        "device_id",
        delivery.deviceId,
        "device_code",
        delivery.deviceCode,
        "message",
        error,
        "request_payload",
        delivery.body,
        "response_payload",
        responseJson,
        "completed_at_ms",
        completedAt,
    };
    static const ruvia::redis_script script(service::access::persistence::kDeliveryResultScript);
    const auto reply = co_await ruvia::redis(context).eval_script(script, keys, arguments);
    if (!reply.is_null() && !reply.is_string()) {
        infra::redis::throwReplyError("enqueue open access delivery result", reply);
    }
}

std::chrono::milliseconds retryDelay(std::int64_t attempts) {
    auto delay = kRetryInitialDelay;
    for (std::int64_t attempt = 1; attempt < attempts && delay < kRetryMaximumDelay; ++attempt) {
        delay *= 2;
    }
    return std::min(delay, kRetryMaximumDelay);
}

ruvia::task<RetryClaim> claimRetries(ruvia::web_worker_context& context) {
    RetryClaim claim;
    claim.token = service::infra::nextUuidV7(context.worker_state<service::common::UuidV7State>());
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto channel = message::access::retryDeadlineChannel(identity.channels);
    const std::string_view keys[]{ DeliveryRetryRecord::kScheduleKey, channel };
    const auto leaseText = std::to_string(kRetryClaimLease.count());
    const auto limitText = std::to_string(kTargetConcurrency);
    const std::string_view arguments[]{ leaseText, limitText, DeliveryRetryRecord::kEntryPrefix, claim.token };
    static const ruvia::redis_script script(persistence::kClaimRetryScript);
    const auto reply = co_await ruvia::redis(context).eval_script(script, keys, arguments);
    if (!reply.is_array() || reply.array().size() != 2 || !reply.array()[0].is_array() || reply.array()[0].array().size() > kTargetConcurrency) {
        infra::redis::throwReplyError("claim delivery retries", reply);
    }
    claim.records.reserve(reply.array()[0].array().size());
    for (const auto& entry : reply.array()[0].array()) {
        if (entry.kind() != ruvia::redis_value::kind_type::array || entry.array().size() != 2 ||
            !entry.array()[0].is_string()) {
            infra::redis::throwReplyError("claim delivery retries", reply);
        }
        claim.records.push_back(DeliveryRetryRecord::decode(std::string(entry.array()[0].string()), entry.array()[1]));
    }
    const auto& next = reply.array()[1];
    if (next.kind() == ruvia::redis_value::kind_type::integer && next.integer() >= 0) {
        claim.wait = std::chrono::milliseconds(next.integer());
    } else if (!next.is_null()) {
        infra::redis::throwReplyError("claim delivery retries", reply);
    }
    co_return claim;
}

ruvia::task<void> prepareRetries(ruvia::web_worker_context& context, const RetryClaim& claim, std::span<RetryTarget> targets) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto channel = message::access::retryDeadlineChannel(identity.channels);
    std::array<std::string, kTargetConcurrency * 2> storage;
    std::array<std::string_view, 2 + kTargetConcurrency * 2> keys{ DeliveryRetryRecord::kScheduleKey, channel };
    std::array<std::string_view, 1 + kTargetConcurrency * 3> arguments{ claim.token };
    for (std::size_t i = 0; i < targets.size(); ++i) {
        const auto& record = claim.records[i];
        keys[2 + 2 * i] = storage[2 * i] = DeliveryRetryRecord::entryKey(record.id);
        keys[3 + 2 * i] = storage[2 * i + 1] = deliveryProgressKey(record.delivery.eventType, record.delivery.id);
        arguments[1 + 3 * i] = record.id;
        arguments[2 + 3 * i] = record.targetId;
        arguments[3 + 3 * i] = targets[i].target ? "1" : "0";
    }
    static const ruvia::redis_script script(persistence::kPrepareRetryScript);
    const auto reply = co_await ruvia::redis(context).eval_script(script, std::span(keys).first(2 + targets.size() * 2), std::span(arguments).first(1 + targets.size() * 3));
    if (!reply.is_array() || reply.array().size() != targets.size()) {
        infra::redis::throwReplyError("prepare delivery retries", reply);
    }
    for (std::size_t i = 0; i < targets.size(); ++i) {
        const auto& status = reply.array()[i];
        try {
            if (!status.is_integer() || (status.integer() != 0 && status.integer() != 1)) {
                slotError("prepare delivery retry", status);
            }
            if (status.integer() == 0) {
                targets[i].target = nullptr;
            }
        } catch (...) {
            targets[i].error = std::current_exception();
        }
    }
}

} // namespace service::access::delivery
