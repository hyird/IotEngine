#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>
#include <ruvia/utf8.h>

#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/defaults.h"
#include "service/utils/hex.h"

namespace service::message {

// Protocols share the envelope, but point IDs and their payloads are device-defined.
RUVIA_MODEL(PointReport, RUVIA_REQUIRED_FIELD(values, ruvia::json_object));

struct ParsedDeviceMessage {
    std::string acquisitionId;
    bool historyOnly = false;
    std::string configurationDigest;
    std::int64_t configurationEpoch = -1;
    // 原始帧身份独立于历史幂等 ID，按 rawPayloads 相同顺序排列。
    std::vector<std::string> rawPacketIds;
    std::string eventKind = "sample";
    std::string messageId;
    std::string causationId;
    std::string linkId;
    std::string deviceId;
    std::string modelId;
    std::string deviceCode;
    std::string protocol;
    std::string connectionId;
    std::int64_t occurredAtMs = 0;
    std::int64_t observedAtMs = 0;
    std::string storagePolicy = "report";
    // 历史存储间隔（秒，0..86400）：同一设备同一存储流两条非 history_only 历史至少相隔该时长，0 不限。
    std::int64_t storageIntervalSeconds = 0;
    std::int64_t onlineWindowMs = 300000;
    std::string source = "push";
    // 分区版本和流条目 ID 的定宽排序键；观测时间相同时按发布顺序裁决。
    std::string sequence;
    std::string valuesJson;
    std::vector<std::vector<std::uint8_t>> rawPayloads;
    // 仅带有派生定义的原始样本携带投影，禁止传输协议连接配置。
    std::string derivedJson;
    // 消费时用实时配置核对过期任务；本地裁决，不接受流中的标志。
    bool derivedRevoked = false;
};

inline std::int64_t effectiveObservedAt(std::int64_t observedAtMs, std::int64_t occurredAtMs) noexcept {
    if (occurredAtMs <= 0) {
        return std::max<std::int64_t>(observedAtMs, 0);
    }
    if (observedAtMs <= 0 || observedAtMs > occurredAtMs) {
        return occurredAtMs;
    }
    return observedAtMs;
}

inline std::string rawPayloadsJson(const std::vector<std::vector<std::uint8_t>>& payloads) {
    ruvia::model_array<ruvia::model_string> encoded;
    encoded.reserve(payloads.size());
    for (const auto& payload : payloads) {
        encoded.emplace_back(ruvia::encode_upper_hex(std::as_bytes(std::span(payload))));
    }
    return ruvia::to_json(encoded);
}

inline std::vector<std::vector<std::uint8_t>> rawPayloadsFromJson(std::string_view value) {
    const auto encoded = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(value);
    if (!encoded) {
        return {};
    }
    std::vector<std::vector<std::uint8_t>> result;
    result.reserve(encoded->size());
    for (const auto& hex : *encoded) {
        auto payload = service::utils::fromHex(hex.view());
        if (payload.empty() && !hex.empty()) {
            return {};
        }
        result.push_back(std::move(payload));
    }
    return result;
}

inline ruvia::model_array<ruvia::model_string> rawPacketIds(const ParsedDeviceMessage& message) {
    ruvia::model_array<ruvia::model_string> ids;
    ids.reserve(message.rawPacketIds.size());
    for (const auto& id : message.rawPacketIds) {
        ids.emplace_back(id);
    }
    return ids;
}

inline std::vector<StreamField> parsedFields(const ParsedDeviceMessage& message) {
    std::vector<StreamField> fields{ { "event_id", message.messageId },
                                     { "acquisition_id", message.acquisitionId },
                                     { "raw_packet_ids", ruvia::to_json(rawPacketIds(message)) },
                                     { "event_type", "device.data.parsed" },
                                     { "schema_version", std::string(kMessageSchemaVersion) },
                                     { "aggregate_id", message.deviceId },
                                     { "model_id", message.modelId },
                                     { "event_kind", message.eventKind },
                                     { "history_only", message.historyOnly ? "1" : "0" },
                                     { "configuration_digest", message.configurationDigest },
                                     { "configuration_epoch", std::to_string(message.configurationEpoch) },
                                     { "message_id", message.messageId },
                                     { "causation_id", message.causationId },
                                     { "link_id", message.linkId },
                                     { "device_id", message.deviceId },
                                     { "device_code", message.deviceCode },
                                     { "protocol", message.protocol },
                                     { "connection_id", message.connectionId },
                                     { "occurred_at_ms", std::to_string(message.occurredAtMs) },
                                     { "observed_at_ms", std::to_string(message.observedAtMs) },
                                     { "storage_policy", message.storagePolicy },
                                     { "storage_interval_seconds", std::to_string(message.storageIntervalSeconds) },
                                     { "online_window_ms", std::to_string(message.onlineWindowMs) },
                                     { "source", message.source },
                                     { "sequence", message.sequence },
                                     { "values_json", message.valuesJson },
                                     { "raw_payload_hex", rawPayloadsJson(message.rawPayloads) } };
    if (!message.derivedJson.empty()) {
        fields.push_back({ "derived_json", message.derivedJson });
    }
    return fields;
}

inline ParsedDeviceMessage parsedFrom(const StreamMessage& message) {
    const auto require = [&message](std::string_view name) {
        const auto value = message.get(name);
        if (value.empty()) {
            throw std::runtime_error("Missing parsed packet field: " + std::string(name));
        }
        return value;
    };
    const auto integer = [&require](std::string_view name) {
        const auto result = ruvia::parse_integer<std::int64_t>(require(name));
        if (!result) {
            throw std::runtime_error("Invalid parsed packet integer: " + std::string(name));
        }
        return *result;
    };
    ParsedDeviceMessage parsed;
    parsed.acquisitionId = std::string(require("acquisition_id"));
    const auto packetIds = message.get("raw_packet_ids");
    if (!packetIds.empty()) {
        auto ids = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(packetIds);
        if (!ids) {
            throw std::runtime_error("Invalid raw packet IDs");
        }
        parsed.rawPacketIds.reserve(ids->size());
        for (auto& id : *ids) {
            parsed.rawPacketIds.push_back(std::move(id).take_string());
        }
    }
    parsed.eventKind = message.get("event_kind").empty() ? "sample" : std::string(message.get("event_kind"));
    if (parsed.eventKind != "sample" && parsed.eventKind != "image" && parsed.eventKind != "derived_expiry") {
        throw std::runtime_error("Invalid telemetry event kind");
    }
    parsed.configurationDigest = std::string(message.get("configuration_digest"));
    parsed.derivedJson = message.get("derived_json");
    const auto configurationEpoch = message.get("configuration_epoch");
    if (!configurationEpoch.empty()) {
        parsed.configurationEpoch = integer("configuration_epoch");
    }
    const auto historyOnly = message.get("history_only");
    if (!historyOnly.empty() && historyOnly != "0" && historyOnly != "1") {
        throw std::runtime_error("Invalid telemetry history-only flag");
    }
    parsed.historyOnly = historyOnly == "1";
    parsed.modelId = std::string(message.get("model_id"));
    if (!parsed.modelId.empty() && !ruvia::uuid::try_parse(parsed.modelId)) {
        throw std::runtime_error("Invalid telemetry model UUID");
    }
    parsed.messageId = std::string(require("message_id"));
    parsed.causationId = std::string(require("causation_id"));
    parsed.linkId = std::string(require("link_id"));
    parsed.deviceId = std::string(require("device_id"));
    parsed.deviceCode = std::string(require("device_code"));
    parsed.protocol = std::string(require("protocol"));
    parsed.connectionId = std::string(require("connection_id"));
    parsed.occurredAtMs = integer("occurred_at_ms");
    parsed.observedAtMs = integer("observed_at_ms");
    parsed.observedAtMs = effectiveObservedAt(parsed.observedAtMs, parsed.occurredAtMs);
    parsed.storagePolicy = std::string(require("storage_policy"));
    if (parsed.storagePolicy != "report" && parsed.storagePolicy != "change") {
        throw std::runtime_error("Invalid parsed packet storage policy");
    }
    parsed.storageIntervalSeconds = integer("storage_interval_seconds");
    if (parsed.storageIntervalSeconds < 0 || parsed.storageIntervalSeconds > kStorageIntervalSecondsMaximum) {
        throw std::runtime_error("Invalid parsed packet storage interval");
    }
    const auto onlineWindow = message.get("online_window_ms");
    if (!onlineWindow.empty()) {
        const auto result = ruvia::parse_integer<std::int64_t>(onlineWindow);
        if (!result) {
            throw std::runtime_error("Invalid parsed packet online window");
        }
        parsed.onlineWindowMs = std::clamp<std::int64_t>(*result, 1000, 2592000000LL);
    }
    parsed.source = std::string(require("source"));
    parsed.sequence = std::string(message.get("sequence"));
    const auto values = require("values_json");
    if (!ruvia::is_valid_utf8(values)) {
        throw std::runtime_error("Invalid telemetry UTF-8");
    }
    parsed.valuesJson = values;
    const auto payload = require("raw_payload_hex");
    parsed.rawPayloads = rawPayloadsFromJson(payload);
    if (parsed.rawPayloads.empty() && payload != "[]") {
        throw std::runtime_error("Invalid parsed packet HEX payload array");
    }
    return parsed;
}

} // namespace service::message
