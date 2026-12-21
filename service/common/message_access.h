#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

#include "service/common/redis_scope.h"
#include "service/utils/json.h"

namespace service::message {

inline constexpr std::array<std::string_view, 6> kWebhookEvents{
    "device.data.reported",
    "device.image.reported",
    "device.command.accepted",
    "device.command.updated",
    "device.alert.triggered",
    "device.alert.resolved",
};

inline bool supportedEvent(std::string_view value) {
    return std::find(kWebhookEvents.begin(), kWebhookEvents.end(), value) != kWebhookEvents.end();
}

inline std::string openMqttTopic(std::string_view deviceId) {
    return "iot/" + std::string(deviceId);
}

inline std::string webhookEnvelope(std::string_view eventType, std::string_view occurredAt, std::string_view deliveryId, std::string_view dataJson) {
    return "{\"event\":" + service::utils::jsonQuoted(eventType) +
        ",\"time\":" + service::utils::jsonQuoted(occurredAt) +
        ",\"deliveryId\":" + service::utils::jsonQuoted(deliveryId) +
        ",\"data\":" + std::string(dataJson) + "}";
}

} // namespace service::message

namespace service::message::access::session {

inline constexpr std::string_view kActiveVersionKey{ "iot:open-access:session:active" };
inline constexpr std::string_view kVersionPrefix{ "iot:open-access:session:version:" };
inline constexpr std::string_view kCatalogRevisionKey{ "iot:open-access:catalog:revision" };

inline std::string encode(std::string_view id, std::string_view name, std::string_view status, std::string_view expiresAtMs, std::string_view scopes, std::string_view deviceIds) {
    std::string result;
    result.reserve(id.size() + name.size() + status.size() + expiresAtMs.size() + scopes.size() + deviceIds.size() + 5);
    for (const auto field : { id, name, status, expiresAtMs, scopes, deviceIds }) {
        if (!result.empty()) {
            result.push_back('\0');
        }
        result.append(field);
    }
    return result;
}

struct Entry final {
    std::string id;
    std::string name;
    std::string status;
    std::int64_t expiresAtMs{ 0 };
    std::set<std::string, std::less<>> scopes;
    std::set<std::string, std::less<>> deviceIds;
};

inline std::vector<std::string> parseStringArray(std::string_view json) {
    std::vector<std::string> result;
    const auto array = ruvia::json_value::parse(json);
    if (!array.has_value() || !array.value().is_array()) {
        throw std::runtime_error("invalid projected access-session array");
    }
    const auto parsed = array.value().get<ruvia::model_array<ruvia::model_string>>();
    if (!parsed) {
        throw std::runtime_error("invalid projected access-session array");
    }
    result.reserve(parsed->size());
    for (const auto& item : *parsed) {
        result.emplace_back(item.view());
    }
    return result;
}

inline Entry decode(std::string_view encoded) {
    std::vector<std::string_view> fields;
    fields.reserve(6);
    std::size_t begin = 0;
    while (fields.size() < 5) {
        const auto end = encoded.find('\0', begin);
        if (end == std::string_view::npos) {
            throw std::runtime_error("invalid projected access-session entry");
        }
        fields.push_back(encoded.substr(begin, end - begin));
        begin = end + 1;
    }
    fields.push_back(encoded.substr(begin));
    Entry result;
    result.id.assign(fields[0]);
    result.name.assign(fields[1]);
    result.status.assign(fields[2]);
    const auto expiration = ruvia::parse_integer<std::int64_t>(fields[3]);
    if (!expiration) {
        throw std::runtime_error("invalid projected access-session expiration");
    }
    result.expiresAtMs = *expiration;
    for (auto& scope : parseStringArray(fields[4])) {
        result.scopes.emplace(std::move(scope));
    }
    for (auto& device : parseStringArray(fields[5])) {
        result.deviceIds.emplace(std::move(device));
    }
    return result;
}

inline bool expired(const Entry& entry, std::int64_t nowMs) noexcept {
    return entry.expiresAtMs > 0 && entry.expiresAtMs <= nowMs;
}

} // namespace service::message::access::session

namespace service::message::access::stream {

inline constexpr std::string_view kEventBase{ "iot:channel:open-access:event" };
inline constexpr std::string_view kAuditBase{ "iot:channel:open-access:audit" };
inline constexpr std::string_view kDeliveryResultBase{
    "iot:channel:open-access:delivery-result"
};
inline constexpr std::string_view kCatalogChangesBase{
    "iot:channel:open-access:config-change"
};
inline constexpr std::string_view kSessionChangesBase{
    "iot:channel:open-access:session-change"
};

inline std::string event() {
    return std::string(kEventBase);
}

inline std::string audit() {
    return std::string(kAuditBase);
}

inline std::string deliveryResult() {
    return std::string(kDeliveryResultBase);
}

inline std::string catalogChanges(std::size_t workerIndex) {
    return std::string(kCatalogChangesBase) + ":" + std::to_string(workerIndex);
}

inline std::string sessionChanges() {
    return std::string(kSessionChangesBase);
}

inline constexpr std::size_t kEventCapacity = 100000;
inline constexpr std::int64_t kEventPublicationTtlSeconds = 7 * 24 * 60 * 60;

inline std::string eventPublicationKey(std::string_view eventId, std::string_view eventType) {
    return "iot:open-access:event:published:" + std::string(eventType) + ":" + std::string(eventId);
}

// 回调仅同步编码命令；不可保留指向事件或局部参数的视图。
template <typename Encode>
auto encodeEventPublication(const RedisChannelScope& scope, std::string_view eventId, std::string_view eventType, std::string_view deviceId, std::string_view deviceCode, std::int64_t occurredAtMs, std::string_view dataJson, std::string_view instance, Encode encode) {
    const auto stream = event();
    const auto receipt = eventPublicationKey(eventId, eventType);
    const auto wake = workerWakeStream(std::nullopt, instance);
    const auto channel = consumer::inputChannel(scope, stream);
    const auto wakeChannel = consumer::inputChannel(scope, wake);
    const auto capacity = std::to_string(kEventCapacity);
    const auto ttl = std::to_string(kEventPublicationTtlSeconds);
    const auto wakeCapacity = std::to_string(kWorkerWakeCapacity);
    const auto timestamp = std::to_string(occurredAtMs);
    const std::string_view keys[]{ stream, receipt, wake, channel, wakeChannel };
    const std::string_view arguments[]{
        capacity,
        ttl,
        wakeCapacity,
        workerStreamTaskName(WorkerStreamTask::Webhook),
        "event_id",
        eventId,
        "event_type",
        eventType,
        "device_id",
        deviceId,
        "device_code",
        deviceCode,
        "occurred_at_ms",
        timestamp,
        "data_json",
        dataJson,
    };
    return encode(keys, arguments);
}

} // namespace service::message::access::stream

namespace service::message::access {

inline constexpr std::string_view kRpcComponent{ "access" };
inline constexpr std::string_view kRefreshOperation{ "refresh" };
inline constexpr std::string_view kAuditOperation{ "audit" };

// access.audit: open-access request audit forwarded by the module to the feature.
RUVIA_MODEL(AuditRequest, RUVIA_OPTIONAL_FIELD(action, ruvia::model_string), RUVIA_OPTIONAL_FIELD(accessKeyId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(method, ruvia::model_string), RUVIA_OPTIONAL_FIELD(target, ruvia::model_string), RUVIA_OPTIONAL_FIELD(requestIp, ruvia::model_string), RUVIA_OPTIONAL_FIELD(httpStatus, std::int64_t), RUVIA_OPTIONAL_FIELD(deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(requestPayload, ruvia::json_value), RUVIA_OPTIONAL_FIELD(responsePayload, ruvia::json_value));

} // namespace service::message::access
