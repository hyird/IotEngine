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

#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/defaults.h"
#include "service/utils/hex.h"
#include "service/utils/json.h"

namespace service::message {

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
    // 进入 parsedStream 的遥测（采集与派生）的发布顺序：条目 ID 的定宽可排序文本，由 Dispatch 扇出时写入。
    // 派生输出在状态 CAS 内追加到 parsedStream，相同观测时间下以此裁决最新值；直接扇出的边缘原始遥测为空。
    std::string sequence;
    std::string valuesJson;
    std::vector<std::vector<std::uint8_t>> rawPayloads;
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
    std::string result{ "[" };
    for (std::size_t index = 0; index < payloads.size(); ++index) {
        if (index != 0) {
            result.push_back(',');
        }
        result.push_back('"');
        ruvia::append_upper_hex(result, std::as_bytes(std::span(payloads[index])));
        result.push_back('"');
    }
    result.push_back(']');
    return result;
}

inline std::vector<std::vector<std::uint8_t>> rawPayloadsFromJson(std::string_view value) {
    std::vector<std::vector<std::uint8_t>> result;
    std::size_t offset = 0;
    const auto skipWhitespace = [&] {
        while (offset < value.size() && (value[offset] == ' ' || value[offset] == '\n' || value[offset] == '\r' || value[offset] == '\t')) {
            ++offset;
        }
    };
    skipWhitespace();
    if (offset == value.size() || value[offset++] != '[') {
        return {};
    }
    skipWhitespace();
    if (offset < value.size() && value[offset] == ']') {
        ++offset;
        skipWhitespace();
        return offset == value.size() ? result : std::vector<std::vector<std::uint8_t>>{};
    }
    while (offset < value.size()) {
        if (value[offset++] != '"') {
            return {};
        }
        const auto end = value.find('"', offset);
        if (end == std::string_view::npos) {
            return {};
        }
        const auto hex = value.substr(offset, end - offset);
        auto payload = service::utils::fromHex(hex);
        if (payload.empty() && !hex.empty()) {
            return {};
        }
        result.push_back(std::move(payload));
        offset = end + 1;
        skipWhitespace();
        if (offset == value.size()) {
            return {};
        }
        if (value[offset] == ']') {
            ++offset;
            skipWhitespace();
            return offset == value.size() ? result : std::vector<std::vector<std::uint8_t>>{};
        }
        if (value[offset++] != ',') {
            return {};
        }
        skipWhitespace();
    }
    return {};
}

inline std::vector<StreamField> parsedFields(const ParsedDeviceMessage& message) {
    std::string packetIds = "[";
    for (const auto& id : message.rawPacketIds) {
        if (packetIds.size() > 1) {
            packetIds += ',';
        }
        packetIds += service::utils::jsonQuoted(id);
    }
    packetIds += ']';
    return { { "event_id", message.messageId },
             { "acquisition_id", message.acquisitionId },
             { "raw_packet_ids", packetIds },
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
        const auto array = ruvia::json_value::parse(packetIds);
        if (!array.has_value() || !array.value().is_array()) {
            throw std::runtime_error("Invalid raw packet IDs");
        }
        const auto ids = array.value().get<ruvia::model_array<ruvia::model_string>>();
        if (!ids) {
            throw std::runtime_error("Invalid raw packet IDs");
        }
        for (const auto& id : *ids) {
            parsed.rawPacketIds.emplace_back(id.view());
        }
    }
    parsed.eventKind = message.get("event_kind").empty() ? "sample" : std::string(message.get("event_kind"));
    if (parsed.eventKind != "sample" && parsed.eventKind != "image") {
        throw std::runtime_error("Invalid telemetry event kind");
    }
    parsed.configurationDigest = std::string(message.get("configuration_digest"));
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
    // 升级前写入流的条目没有该字段，按 0（不限）处理。
    if (const auto interval = message.get("storage_interval_seconds"); !interval.empty()) {
        const auto seconds = ruvia::parse_integer<std::int64_t>(interval);
        if (!seconds || *seconds < 0 || *seconds > kStorageIntervalSecondsMaximum) {
            throw std::runtime_error("Invalid parsed packet storage interval");
        }
        parsed.storageIntervalSeconds = *seconds;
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
    parsed.valuesJson = std::string(require("values_json"));
    const auto payload = require("raw_payload_hex");
    parsed.rawPayloads = rawPayloadsFromJson(payload);
    if (parsed.rawPayloads.empty() && payload != "[]") {
        throw std::runtime_error("Invalid parsed packet HEX payload array");
    }
    return parsed;
}

} // namespace service::message
