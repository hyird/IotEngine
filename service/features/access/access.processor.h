#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <iterator>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/access/access.message.h"
#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/access/access.entity.h"
#include "service/features/access/access.types.h"
#include "service/features/live/live.processor.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/utils/json.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::access::session {

template <typename Context>
ruvia::task<void> refresh(Context& context, bool onlyIfMissing = false) {
    for (int attempt = 0; attempt < 4; ++attempt) {
        const auto expected = (co_await redis(context).get(service::message::access::session::kActiveVersionKey)).value_or("");
        if (onlyIfMissing && !expected.empty()) {
            co_return;
        }
        const auto expiresAtMs = (ruvia::db_expr::coalesce({ (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (service::open_access::entities::OpenAccessKeyEntity::column<"expires_at">("key").to_expr())) * ruvia::db_expr::value(std::int64_t{ 1000 })).cast(ruvia::db_data_type::big_int), ruvia::db_expr::value(std::int64_t{ 0 }) })).cast(ruvia::db_data_type::text);
        const std::array bindingOrder{
            service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").asc()
        };
        const auto bindingIds = ruvia::pg_expr::jsonb_agg(
            service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").to_expr().cast(ruvia::db_data_type::text),
            bindingOrder
        );
        const auto bindingIdsOrEmpty = ruvia::db_expr::coalesce({ ruvia::pg_expr::filter(bindingIds, service::open_access::entities::OpenAccessKeyDeviceEntity::column<"device_id">("binding").is_not_null()), (ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb) });
        auto snapshotBuilder = db(context).template repository<service::open_access::entities::OpenAccessKeyEntity>().query_builder("key");
        snapshotBuilder.select({ service::open_access::entities::OpenAccessKeyEntity::column<"access_key_hash">("key").select(), { "id", (service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").to_expr()).cast(ruvia::db_data_type::text) }, service::open_access::entities::OpenAccessKeyEntity::column<"name">("key").select(), { "status", (service::open_access::entities::OpenAccessKeyEntity::column<"status">("key").to_expr()).cast(ruvia::db_data_type::text) }, { "expires_at_ms", expiresAtMs }, { "scopes", (service::open_access::entities::OpenAccessKeyEntity::column<"scopes">("key").to_expr()).cast(ruvia::db_data_type::text) }, { "device_ids", (bindingIdsOrEmpty).cast(ruvia::db_data_type::text) } }).template join<service::open_access::entities::OpenAccessKeyDeviceEntity>(ruvia::db_join_type::left, "binding", service::open_access::entities::OpenAccessKeyDeviceEntity::column<"access_key_id">("binding") == service::open_access::entities::OpenAccessKeyEntity::column<"id">("key")).where(service::open_access::entities::OpenAccessKeyEntity::column<"deleted_at">("key").is_null()).group_by({ service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").to_expr() }).order_by(service::open_access::entities::OpenAccessKeyEntity::column<"id">("key").asc());
        const auto rows = co_await snapshotBuilder.template get_many<persistence::SessionSnapshot>();

        const auto version = service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>());
        const auto versionKey = std::string(service::message::access::session::kVersionPrefix) + version;
        constexpr std::size_t chunkSize = 128;
        for (std::size_t offset = 0; offset < rows.size(); offset += chunkSize) {
            const auto end = std::min(rows.size(), offset + chunkSize);
            std::vector<std::string> encoded;
            std::vector<std::pair<std::string_view, std::string_view>> fields;
            encoded.reserve(end - offset);
            fields.reserve(end - offset);
            for (std::size_t index = offset; index < end; ++index) {
                const auto& row = rows[index];
                encoded.push_back(service::message::access::session::encode(row.template get<"id">(), row.template get<"name">(), row.template get<"status">(), row.template get<"expires_at_ms">(), row.template get<"scopes">(), row.template get<"device_ids">()));
                fields.emplace_back(row.template get<"access_key_hash">(), encoded.back());
            }
            auto batch = redis(context).pipeline();
            batch.hset(versionKey, fields);
            batch.expire(versionKey, std::chrono::seconds(600));
            service::utils::redis::requirePipelineSuccess("stage session projection", co_await std::move(batch).exec());
        }
        if (rows.empty()) {
            (void)co_await redis(context).hset(versionKey, "__ready", "1");
            (void)co_await redis(context).expire(versionKey, std::chrono::seconds(600));
        }
        const auto count = std::to_string(rows.empty() ? 1 : rows.size());
        const std::string_view keys[]{ service::message::access::session::kActiveVersionKey, versionKey };
        const std::string_view args[]{ version, service::message::access::session::kVersionPrefix, "120", expected, count };
        static const ruvia::redis_script script(persistence::kSessionActivateScript);
        const auto reply = co_await redis(context).eval_script(script, keys, args);
        if (reply.is_null()) {
            continue;
        }
        if (!reply.is_string()) {
            service::utils::redis::throwValue("activate access-session projection", reply);
        }
        co_await service::live::publish(redis(context), context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::message::live::topic::kAccess);
        co_return;
    }
    throw std::runtime_error("access sessions changed repeatedly during publication");
}

template <typename Context>
ruvia::task<void> ensure(Context& context) {
    if (co_await redis(context).get(service::message::access::session::kActiveVersionKey)) {
        co_return;
    }
    co_await refresh(context, true);
}

// 消费访问会话变更：存在未处理且影响会话的事件（access_key、device）时重建会话投影，随后持久化消费回执。
ruvia::task<void> applyChanges(ruvia::web_worker_context& context, std::string_view receiptConsumer, const std::vector<message::StreamMessage>& messages);

} // namespace service::access::session

namespace service::access::delivery {

std::string openMqttTopic(std::string_view deviceId);

std::string webhookEnvelope(std::string_view eventType, std::string_view occurredAt, std::string_view deliveryId, std::string_view dataJson);

ruvia::task<BoundDevices> loadBoundDevices(ruvia::web_worker_context& context);

// 首次投递和每批到期认领都从 PostgreSQL 读取当前授权，仅查询本批设备和目标。
ruvia::task<Catalog> loadCatalog(ruvia::web_worker_context& context, std::span<const std::string_view> deviceIds, std::span<const std::string_view> targetIds = {});

ruvia::task<BoundDevices> reloadCatalog(ruvia::web_worker_context& context, std::string_view receiptConsumer, const std::vector<message::StreamMessage>& messages);

ruvia::task<void> persistResults(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages);

ruvia::task<void> persistAudits(
    ruvia::web_worker_context& context,
    const std::vector<message::StreamMessage>& messages
);

class DeliveryProcessor final {
  public:
    static std::string deviceReference(std::string_view id, std::string_view code, std::string_view name);

    static std::string jsonFieldOr(const ruvia::json_value& object, std::string_view field, std::string_view fallback);

    static std::string mergeEventData(std::string_view deviceJson, std::string_view rawData);

    static std::string imageEventData(std::string_view deviceJson, std::string_view rawData, std::string_view occurredAt);

    static std::string commandEventData(std::string_view deviceJson, const ruvia::json_value& payload);

    static std::string formatRealtimeData(std::string_view deviceId, const DeviceCatalog& device, std::span<const ruvia::redis_key_value> reply);

    static ruvia::task<std::unordered_map<std::string, std::string>> loadRealtimeDataBatch(
        ruvia::web_worker_context& context,
        const std::vector<std::string>& deviceIds,
        const Catalog& catalog
    );

    static ruvia::task<std::string> realtimeData(ruvia::web_worker_context& context, std::string_view deviceId, const DeviceCatalog& device);

    static ruvia::task<Delivery> buildDelivery(
        ruvia::web_worker_context& context,
        const message::StreamMessage& message,
        const DeviceCatalog& catalog,
        const std::unordered_map<std::string, std::string>* preloadedRealtime = nullptr
    );

    static constexpr std::int64_t kDeliveryProgressTtlSeconds = 7 * 24 * 60 * 60;

    static ruvia::task<std::vector<const Target*>> initialTargets(ruvia::web_worker_context& context, const Delivery& delivery, std::span<const Target> candidates);

    static ruvia::task<void> enqueueResult(
        ruvia::web_worker_context& context,
        const Target& target,
        const Delivery& delivery,
        const DeliveryResponse& response,
        bool success,
        std::string_view claimToken,
        std::int64_t previousAttempts
    );

    // 首次失败起保留期与投递进度一致；重排只改变分数，不延长原始 TTL。
    static constexpr std::chrono::milliseconds kRetryInitialDelay{ 1000 };
    static constexpr std::chrono::milliseconds kRetryMaximumDelay = std::chrono::minutes(30);
    // 认领租约覆盖最长 30 秒的投递超时；认领者失联后条目到期，由其他 Worker 接手。
    static constexpr std::chrono::milliseconds kRetryClaimLease = std::chrono::minutes(2);
    // 一次认领的条目并发投递，与单事件目标并发上限一致。
    static constexpr std::size_t kRetryClaimLimit = 4;

    // 第 attempts 次失败后的等待：1 秒起逐次翻倍，封顶 30 分钟。
    static std::chrono::milliseconds retryDelay(std::int64_t attempts);

    struct RetryClaim final {
        std::vector<DeliveryRetryRecord> records;
        std::string token;
        std::optional<std::chrono::milliseconds> wait;
    };

    static ruvia::task<RetryClaim> claimRetries(ruvia::web_worker_context& context);

    static ruvia::task<bool> prepareRetry(ruvia::web_worker_context& context, const DeliveryRetryRecord& record, std::string_view token, bool authorized);
};

} // namespace service::access::delivery

namespace service::access::event {

// 将一条开放接入事件按 service::message::access::stream 契约加入 pipeline（scriptSha 为 kPublishEventScript）。
template <typename Pipeline>
void queue(Pipeline& pipeline, const service::message::RedisChannelScope& scope, std::string_view scriptSha, std::string_view eventId, std::string_view eventType, std::string_view deviceId, std::string_view deviceCode, std::int64_t occurredAtMs, std::string_view dataJson) {
    service::message::access::stream::encodeEventPublication(
        scope,
        eventId,
        eventType,
        deviceId,
        deviceCode,
        occurredAtMs,
        dataJson,
        [&](const auto& keys, const auto& args) {
            pipeline.eval_sha(scriptSha, keys, args);
        }
    );
}

template <typename Redis>
ruvia::task<void> publishMany(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    const std::vector<message::ParsedDeviceMessage>& messages
) {
    if (messages.empty()) {
        co_return;
    }
    (void)co_await service::utils::redis::evalShaPipeline(
        redis,
        service::messaging::stream::publishEventScript(),
        "publish open-access events",
        messages.size(),
        [&](auto& pipeline, std::string_view scriptSha, std::size_t index) {
            const auto& parsed = messages[index];
            const auto eventType = parsed.eventKind == "image" ? "device.image.reported" : "device.data.reported";
            queue(pipeline, scope, scriptSha, parsed.messageId, eventType, parsed.deviceId, parsed.deviceCode, parsed.observedAtMs, parsed.valuesJson);
        }
    );
}

} // namespace service::access::event

namespace service::access::audit {

inline constexpr std::size_t kCapacity = 100000;

template <typename Redis>
ruvia::task<void> publish(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view logId, std::string_view action, std::string_view accessKeyId, std::string_view method, std::string_view target, std::string_view requestIp, std::int64_t httpStatus, std::string_view deviceId = {}, std::string_view requestPayload = "{}", std::string_view responsePayload = "{}") {
    const std::vector<service::message::StreamField> fields{
        { "log_id", std::string(logId) },
        { "access_key_id", std::string(accessKeyId) },
        { "action", std::string(action) },
        { "http_method", std::string(method) },
        { "target", std::string(target) },
        { "request_ip", std::string(requestIp) },
        { "http_status", std::to_string(httpStatus) },
        { "device_id", std::string(deviceId) },
        { "request_payload", std::string(requestPayload) },
        { "response_payload", std::string(responsePayload) },
        { "used_at_ms", std::to_string(service::message::utcNowMilliseconds()) },
    };
    (void)co_await service::utils::redis::add(
        redis,
        scope,
        service::message::access::stream::audit(),
        fields,
        kCapacity
    );
}

} // namespace service::access::audit

namespace service::access {

class AccessAuditor final {
  public:
    template <typename Context>
    static ruvia::task<void> audit(Context& context, const service::message::access::AuditRequest& request) {
        const auto text = [](const std::optional<ruvia::model_string>& value) {
            return value ? std::string(value->view()) : std::string{};
        };
        const auto json = [](const std::optional<ruvia::json_value>& value) {
            return value ? std::string(value->view()) : std::string("{}");
        };
        const auto& httpStatus = request.get<"httpStatus">();
        const auto status = httpStatus.value_or(200);
        const auto action = text(request.get<"action">());
        const auto accessKeyId = text(request.get<"accessKeyId">());
        const auto method = text(request.get<"method">());
        const auto target = text(request.get<"target">());
        const auto requestIp = text(request.get<"requestIp">());
        const auto deviceId = text(request.get<"deviceId">());
        const auto requestPayload = json(request.get<"requestPayload">());
        const auto responsePayload = json(request.get<"responsePayload">());
        const auto& identity = context.template worker_state<std::optional<service::common::WorkerIdentity>>().value();
        co_await audit::publish(
            ruvia::redis(context),
            identity.channels,
            service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()),
            action,
            accessKeyId,
            method,
            target,
            requestIp,
            status,
            deviceId,
            requestPayload,
            responsePayload
        );
    }
};

} // namespace service::access
