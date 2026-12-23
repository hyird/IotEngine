#pragma once

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/decimal_text.h>

#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"

namespace service::message {

inline constexpr std::int64_t kCommandLifetimeMs = 60'000;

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
        const auto result = ruvia::parse_integer<std::int64_t>(value);
        if (!result) {
            throw std::runtime_error("Invalid protocol task integer field: " + std::string(name));
        }
        return *result;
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
