#pragma once

#include <algorithm>
#include <array>
#include <ruvia/binary_text_encoding.h>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <ruvia/model_json.h>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "service/utils/json.h"

namespace service::message::device {

// 设备未配置 timezone 时，设备本地时间按此 UTC 偏移解释。
inline constexpr std::string_view kDefaultTimezone{ "+08:00" };

} // namespace service::message::device

namespace service::message {

inline constexpr std::string_view kMessageSchemaVersion{ "2" };

inline constexpr std::string_view kConfigStreamPrefix = "iot:channel:config:worker:";
inline constexpr std::string_view kEgressStreamPrefix = "iot:channel:socket:egress:worker:";
inline constexpr std::string_view kCommandStreamPrefix = "iot:channel:command:worker:";
inline constexpr std::string_view kLinkEventStreamPrefix = "iot:channel:link:event:worker:";
inline constexpr std::string_view kControlStreamPrefix = "iot:channel:control:worker:";
inline constexpr std::string_view kDeadLetterStreamPrefix = "iot:channel:dead-letter:worker:";

inline std::string workerStream(std::string_view prefix, std::size_t workerIndex, std::string_view suffix, std::string_view instance) {
    return std::string(prefix) + std::string(instance) + ":" + std::to_string(workerIndex) + std::string(suffix);
}

inline std::string configStream(std::size_t workerIndex, std::string_view instance) {
    return workerStream(kConfigStreamPrefix, workerIndex, {}, instance);
}

inline std::string parsedStream() {
    return "iot:v3:telemetry";
}

inline std::string egressStream(std::size_t workerIndex, std::string_view instance) {
    return workerStream(kEgressStreamPrefix, workerIndex, {}, instance);
}

inline std::string commandStream(std::size_t workerIndex, bool highPriority, std::string_view instance) {
    return workerStream(kCommandStreamPrefix, workerIndex, highPriority ? ":high" : ":normal", instance);
}

inline std::string commandResultStream() {
    return "iot:v3:command-result";
}

inline std::string linkEventStream(std::size_t workerIndex, std::string_view instance) {
    return workerStream(kLinkEventStreamPrefix, workerIndex, {}, instance);
}

inline std::string controlStream(std::size_t workerIndex, std::string_view instance) {
    return workerStream(kControlStreamPrefix, workerIndex, {}, instance);
}

inline std::string deadLetterStream(std::size_t workerIndex, std::string_view instance) {
    return workerStream(kDeadLetterStreamPrefix, workerIndex, {}, instance);
}

struct StreamField {
    std::string name;
    std::string value;
};

struct StreamMessage {
    std::string id;
    std::vector<StreamField> fields;

    [[nodiscard]] std::string_view get(std::string_view name) const noexcept {
        for (const auto& field : fields) {
            if (field.name == name) {
                return field.value;
            }
        }
        return {};
    }
};

struct EgressPacket {
    std::string messageId;
    std::string workerInstanceId;
    std::string causationId;
    std::string connectionId;
    std::uint64_t sessionEpoch = 0;
    std::int64_t createdAtMs = 0;
    std::vector<std::uint8_t> payload;
    std::string replyToPacketId;
    std::string acquisitionId;
};

// 协议配置 storageIntervalSeconds 的上限（秒）；协议校验、运行投影与遥测流解码共用。
inline constexpr std::int64_t kStorageIntervalSecondsMaximum = 86400;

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

struct ProtocolTask {
    std::string messageId;
    std::string causationId;
    std::string groupKey;
    std::string protocol;
    std::string transport;
    std::string kind;
    std::string linkId;
    std::string deviceId;
    std::string deviceCode;
    std::string connectionId;
    std::string payload;
    std::string readbackPayload;
    std::string expectedReadbackData;
    std::string expectedValue;
    std::vector<std::pair<std::string, std::string>> elements;
    std::string mqttMessageId;
    bool expectsResponse = true;
    std::int64_t responseTimeoutMs = 3000;
    std::int64_t createdAtMs = 0;
    std::int64_t attempt = 1;
    std::int64_t maxAttempts = 3;
    std::uint64_t sessionEpoch = 0;
};

inline std::int64_t utcNowMilliseconds() noexcept {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()
    )
        .count();
}

inline std::int64_t effectiveObservedAt(std::int64_t observedAtMs, std::int64_t occurredAtMs) noexcept {
    if (occurredAtMs <= 0) {
        return std::max<std::int64_t>(observedAtMs, 0);
    }
    if (observedAtMs <= 0 || observedAtMs > occurredAtMs) {
        return occurredAtMs;
    }
    return observedAtMs;
}

// 把流条目 ID（<毫秒>-<序号>）转为两段各 20 位补零的文本，字典序与条目顺序一致。
inline std::string streamSequence(std::string_view entryId) {
    const auto dash = entryId.find('-');
    if (dash == std::string_view::npos) {
        throw std::runtime_error("Invalid stream entry ID");
    }
    std::string result(41, '0');
    result[20] = '-';
    const auto place = [&result, entryId](std::string_view part, std::size_t end) {
        std::uint64_t value = 0;
        const auto [last, error] = std::from_chars(part.data(), part.data() + part.size(), value);
        if (part.empty() || error != std::errc{} || last != part.data() + part.size()) {
            throw std::runtime_error("Invalid stream entry ID: " + std::string(entryId));
        }
        for (auto position = end; value != 0; value /= 10) {
            result[--position] = static_cast<char>('0' + value % 10);
        }
    };
    place(entryId.substr(0, dash), 20);
    place(entryId.substr(dash + 1), 41);
    return result;
}

inline std::vector<std::uint8_t> fromHex(std::string_view value) {
    if (value.size() % 2 != 0) {
        return {};
    }
    std::vector<std::uint8_t> result(value.size() / 2);
    if (!ruvia::decode_hex(value, std::as_writable_bytes(std::span(result)))) {
        return {};
    }
    return result;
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
        auto payload = fromHex(hex);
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

inline std::vector<StreamField> egressFields(const EgressPacket& packet) {
    return { { "event_id", packet.messageId },
             { "acquisition_id", packet.acquisitionId },
             { "reply_to_packet_id", packet.replyToPacketId },
             { "event_type", "packet.egress" },
             { "schema_version", std::string(kMessageSchemaVersion) },
             { "message_id", packet.messageId },
             { "worker_instance_id", packet.workerInstanceId },
             { "causation_id", packet.causationId },
             { "connection_id", packet.connectionId },
             { "session_epoch", std::to_string(packet.sessionEpoch) },
             { "created_at_ms", std::to_string(packet.createdAtMs) },
             { "payload_hex", ruvia::encode_upper_hex(std::as_bytes(std::span(packet.payload))) } };
}

inline EgressPacket egressFrom(const StreamMessage& message) {
    const auto require = [&message](std::string_view name) {
        const auto value = message.get(name);
        if (value.empty()) {
            throw std::runtime_error("Missing egress field: " + std::string(name));
        }
        return value;
    };
    const auto integer = [&require](std::string_view name) {
        const auto value = require(name);
        std::int64_t result = 0;
        const auto [end, error] =
            std::from_chars(value.data(), value.data() + value.size(), result);
        if (error != std::errc{} || end != value.data() + value.size() || result < 0) {
            throw std::runtime_error("Invalid egress integer field: " + std::string(name));
        }
        return result;
    };
    EgressPacket packet;
    packet.acquisitionId = std::string(require("acquisition_id"));
    packet.replyToPacketId = std::string(message.get("reply_to_packet_id"));
    packet.messageId = std::string(require("message_id"));
    packet.workerInstanceId = std::string(require("worker_instance_id"));
    packet.causationId = std::string(message.get("causation_id"));
    packet.connectionId = std::string(require("connection_id"));
    packet.sessionEpoch = static_cast<std::uint64_t>(integer("session_epoch"));
    packet.createdAtMs = integer("created_at_ms");
    const auto payload = require("payload_hex");
    packet.payload = fromHex(payload);
    if (packet.payload.empty()) {
        throw std::runtime_error("Invalid or empty egress HEX payload");
    }
    return packet;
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
        const auto value = require(name);
        std::int64_t result = 0;
        const auto [end, error] =
            std::from_chars(value.data(), value.data() + value.size(), result);
        if (error != std::errc{} || end != value.data() + value.size()) {
            throw std::runtime_error("Invalid parsed packet integer: " + std::string(name));
        }
        return result;
    };
    ParsedDeviceMessage parsed;
    parsed.acquisitionId = std::string(require("acquisition_id"));
    const auto packetIds = message.get("raw_packet_ids");
    if (!packetIds.empty()) {
        const auto array = ruvia::json_value::parse(packetIds);
        if (!array.has_value() || !array.value().is_array()) {
            throw std::runtime_error("Invalid raw packet IDs");
        }
        const auto ids = array.value().get<ruvia::array<ruvia::string>>();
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
        const auto [end, error] = std::from_chars(interval.data(), interval.data() + interval.size(), parsed.storageIntervalSeconds);
        if (error != std::errc{} || end != interval.data() + interval.size() || parsed.storageIntervalSeconds < 0 || parsed.storageIntervalSeconds > kStorageIntervalSecondsMaximum) {
            throw std::runtime_error("Invalid parsed packet storage interval");
        }
    }
    const auto onlineWindow = message.get("online_window_ms");
    if (!onlineWindow.empty()) {
        std::int64_t result = 0;
        const auto [end, error] =
            std::from_chars(onlineWindow.data(), onlineWindow.data() + onlineWindow.size(), result);
        if (error != std::errc{} || end != onlineWindow.data() + onlineWindow.size()) {
            throw std::runtime_error("Invalid parsed packet online window");
        }
        parsed.onlineWindowMs = std::clamp<std::int64_t>(result, 1000, 2592000000LL);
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

inline std::vector<StreamField> protocolTaskFields(const ProtocolTask& task) {
    std::vector<StreamField> fields{ { "event_id", task.messageId },
                                     { "event_type", "protocol.task" },
                                     { "schema_version", std::string(kMessageSchemaVersion) },
                                     { "aggregate_id", task.deviceId },
                                     { "message_id", task.messageId },
                                     { "causation_id", task.causationId },
                                     { "group_key", task.groupKey },
                                     { "protocol", task.protocol },
                                     { "transport", task.transport },
                                     { "kind", task.kind },
                                     { "link_id", task.linkId },
                                     { "device_id", task.deviceId },
                                     { "device_code", task.deviceCode },
                                     { "connection_id", task.connectionId },
                                     { "payload_hex", task.payload },
                                     { "readback_payload_hex", task.readbackPayload },
                                     { "expected_readback_hex", task.expectedReadbackData },
                                     { "expected_value", task.expectedValue },
                                     { "expects_response", task.expectsResponse ? "1" : "0" },
                                     { "response_timeout_ms", std::to_string(task.responseTimeoutMs) },
                                     { "created_at_ms", std::to_string(task.createdAtMs) },
                                     { "attempt", std::to_string(task.attempt) },
                                     { "max_attempts", std::to_string(task.maxAttempts) },
                                     { "session_epoch", std::to_string(task.sessionEpoch) } };
    if (!task.mqttMessageId.empty()) {
        fields.push_back({ "mqtt_message_id", task.mqttMessageId });
    }
    fields.reserve(fields.size() + task.elements.size());
    for (const auto& [elementId, value] : task.elements) {
        fields.push_back({ "element:" + elementId, value });
    }
    return fields;
}

inline ProtocolTask protocolTaskFrom(const StreamMessage& message) {
    const auto require = [&message](std::string_view name) {
        const auto value = message.get(name);
        if (value.empty()) {
            throw std::runtime_error("Missing protocol task field: " + std::string(name));
        }
        return value;
    };
    const auto integer = [&message, &require](std::string_view name, bool required = true) {
        const auto value = message.get(name);
        if (value.empty()) {
            if (required) {
                (void)require(name);
            }
            return std::int64_t{ 0 };
        }
        std::int64_t result = 0;
        const auto [end, error] =
            std::from_chars(value.data(), value.data() + value.size(), result);
        if (error != std::errc{} || end != value.data() + value.size()) {
            throw std::runtime_error("Invalid protocol task integer field: " + std::string(name));
        }
        return result;
    };
    ProtocolTask task;
    task.messageId = std::string(require("message_id"));
    task.causationId = std::string(message.get("causation_id"));
    task.groupKey = std::string(require("group_key"));
    task.protocol = std::string(require("protocol"));
    task.transport = std::string(require("transport"));
    if (task.transport != "TCP" && task.transport != "RTU" && task.transport != "RAW") {
        throw std::runtime_error("Invalid protocol task transport");
    }
    task.kind = std::string(require("kind"));
    task.linkId = std::string(require("link_id"));
    task.deviceId = std::string(message.get("device_id"));
    task.deviceCode = std::string(message.get("device_code"));
    task.connectionId = std::string(message.get("connection_id"));
    task.payload = std::string(message.get("payload_hex"));
    task.readbackPayload = std::string(message.get("readback_payload_hex"));
    task.expectedReadbackData = std::string(message.get("expected_readback_hex"));
    task.expectedValue = std::string(message.get("expected_value"));
    task.mqttMessageId = std::string(message.get("mqtt_message_id"));
    for (const auto& current : message.fields) {
        if (!current.name.starts_with("element:")) {
            continue;
        }
        const auto elementId = std::string_view(current.name).substr(8);
        if (elementId.empty()) {
            throw std::runtime_error("Invalid protocol task element field");
        }
        task.elements.emplace_back(elementId, current.value);
    }
    if (task.payload.empty() && task.elements.empty()) {
        throw std::runtime_error("Protocol task requires payload_hex or elements");
    }
    const auto expectsResponse = message.get("expects_response");
    task.expectsResponse = expectsResponse.empty() || expectsResponse == "1";
    task.responseTimeoutMs = integer("response_timeout_ms", false);
    if (task.responseTimeoutMs == 0) {
        task.responseTimeoutMs = 3000;
    }
    task.createdAtMs = integer("created_at_ms");
    task.attempt = integer("attempt", false);
    if (task.attempt == 0) {
        task.attempt = 1;
    }
    task.maxAttempts = integer("max_attempts", false);
    if (task.maxAttempts == 0) {
        task.maxAttempts = 3;
    }
    task.attempt = std::clamp<std::int64_t>(task.attempt, 1, 100);
    task.maxAttempts = std::clamp<std::int64_t>(task.maxAttempts, task.attempt, 100);
    task.sessionEpoch = static_cast<std::uint64_t>(integer("session_epoch", false));
    return task;
}

} // namespace service::message
