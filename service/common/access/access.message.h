#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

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

} // namespace service::message

namespace service::message::access::session {

inline constexpr std::string_view kActiveVersionKey{ "iot:open-access:session:active" };
inline constexpr std::string_view kVersionPrefix{ "iot:open-access:session:version:" };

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

inline std::set<std::string, std::less<>> parseStringArray(std::string_view json) {
    auto parsed = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(json);
    if (!parsed) {
        throw std::runtime_error("invalid projected access-session array");
    }
    std::set<std::string, std::less<>> result;
    for (auto& item : *parsed) {
        result.emplace(std::move(item).take_string());
    }
    return result;
}

inline Entry decode(std::string_view encoded) {
    std::array<std::string_view, 6> fields;
    for (std::size_t i = 0; i + 1 < fields.size(); ++i) {
        const auto end = encoded.find('\0');
        if (end == std::string_view::npos) {
            throw std::runtime_error("invalid projected access-session entry");
        }
        fields[i] = encoded.substr(0, end);
        encoded.remove_prefix(end + 1);
    }
    fields.back() = encoded;
    Entry result;
    result.id.assign(fields[0]);
    result.name.assign(fields[1]);
    result.status.assign(fields[2]);
    const auto expiration = ruvia::parse_integer<std::int64_t>(fields[3]);
    if (!expiration) {
        throw std::runtime_error("invalid projected access-session expiration");
    }
    result.expiresAtMs = *expiration;
    result.scopes = parseStringArray(fields[4]);
    result.deviceIds = parseStringArray(fields[5]);
    return result;
}

inline bool expired(const Entry& entry, std::int64_t nowMs) noexcept {
    return entry.expiresAtMs > 0 && entry.expiresAtMs <= nowMs;
}

} // namespace service::message::access::session

namespace service::message::access {

// Borrowed for one awaited port call.
struct AuditRequest final {
    std::string_view action;
    std::string_view accessKeyId;
    std::string_view method;
    std::string_view target;
    std::string_view requestIp;
    std::int64_t httpStatus{ 200 };
    std::string_view deviceId;
    std::string_view requestPayload{ "{}" };
    std::string_view responsePayload{ "{}" };
};

} // namespace service::message::access
