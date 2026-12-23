#include "service/features/open_access/delivery_store.h"

#include <algorithm>
#include <stdexcept>

#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/utf8.h>

#include "service/common/access/access.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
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

} // namespace

ruvia::task<std::vector<const Target*>> initialTargets(ruvia::web_worker_context& context, const Delivery& delivery, std::span<const std::shared_ptr<const Target>> candidates) {
    const auto progress = deliveryProgressKey(delivery.eventType, delivery.id);
    const auto prefix = DeliveryRetryRecord::retryId(delivery.eventType, delivery.id, {});
    const std::string_view keys[]{ progress, DeliveryRetryRecord::kScheduleKey };
    std::vector<std::string_view> args;
    args.reserve(candidates.size() + 2);
    args.push_back(DeliveryRetryRecord::kEntryPrefix);
    args.push_back(prefix);
    for (const auto& target : candidates) {
        args.push_back(target->id);
    }
    static const ruvia::redis_script script(persistence::kInitialTargetsScript);
    const auto reply = co_await ruvia::redis(context).eval_script(script, keys, args);
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        infra::redis::throwReplyError("read initial delivery targets", reply);
    }
    std::vector<const Target*> targets;
    targets.reserve(reply.array().size());
    for (const auto& index : reply.array()) {
        if (index.kind() != ruvia::redis_value::kind_type::integer || index.integer() < 0 || static_cast<std::size_t>(index.integer()) >= candidates.size()) {
            infra::redis::throwReplyError("read initial delivery target index", reply);
        }
        targets.push_back(candidates[static_cast<std::size_t>(index.integer())].get());
    }
    co_return targets;
}

ruvia::task<void> enqueueResult(
    ruvia::web_worker_context& context,
    const Target& target,
    const Delivery& delivery,
    const DeliveryResponse& response,
    std::string_view claimToken,
    std::int64_t previousAttempts
) {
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
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto resultStream = service::message::access::stream::deliveryResult();
    const auto progressKey = deliveryProgressKey(delivery.eventType, delivery.id);
    const auto resultInputChannel = service::message::consumer::inputChannel(identity.channels, resultStream);
    const auto retryChannel = message::access::retryDeadlineChannel(identity.channels);
    const auto retryId = DeliveryRetryRecord::retryId(delivery.eventType, delivery.id, target.id);
    const auto entryKey = DeliveryRetryRecord::entryKey(retryId);
    const auto delay = std::to_string(retryDelay(previousAttempts + 1).count());
    const std::string_view keys[]{
        resultStream,
        progressKey,
        resultInputChannel,
        DeliveryRetryRecord::kScheduleKey,
        entryKey,
        retryChannel
    };
    const auto ttlSeconds = std::to_string(kDeliveryProgressTtlSeconds);
    const auto targetUrl = target.mqtt ? target.url + "/" + MqttPublisher::topic(delivery.deviceId) : target.url;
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
        targetUrl,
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
    if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != 2 ||
        reply.array()[0].kind() != ruvia::redis_value::kind_type::array) {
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

ruvia::task<bool> prepareRetry(ruvia::web_worker_context& context, const DeliveryRetryRecord& record, std::string_view token, bool authorized) {
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    const auto channel = message::access::retryDeadlineChannel(identity.channels);
    const auto entryKey = DeliveryRetryRecord::entryKey(record.id);
    const auto progress = deliveryProgressKey(record.delivery.eventType, record.delivery.id);
    const std::string_view keys[]{ DeliveryRetryRecord::kScheduleKey, entryKey, progress, channel };
    const std::string_view arguments[]{ record.id, token, record.targetId, authorized ? "1" : "0" };
    static const ruvia::redis_script script(persistence::kPrepareRetryScript);
    const auto reply = co_await ruvia::redis(context).eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        infra::redis::throwReplyError("prepare delivery retry", reply);
    }
    co_return reply.integer() == 1;
}

} // namespace service::access::delivery
