#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

namespace service::message::telemetry {

inline std::string latestKey(std::string_view deviceId) {
    return "iot:v2:device:" + std::string(deviceId) + ":latest";
}

inline std::string runtimeKey(std::string_view deviceId) {
    return "iot:v2:runtime:device:" + std::string(deviceId);
}

inline std::string canonicalPointText(std::string_view value, std::string_view dataType) {
    if (dataType != "BOOL") {
        return std::string(value);
    }
    if (value == "true" || value == "1") {
        return "1";
    }
    if (value == "false" || value == "0") {
        return "0";
    }
    return std::string(value);
}

inline ruvia::json_value canonicalPointValue(ruvia::json_value value, std::string_view dataType) {
    if (dataType == "BOOL") {
        if (const auto boolean = value.get<bool>()) {
            return ruvia::json_value::parse(ruvia::to_json(*boolean ? 1 : 0)).value();
        }
        if (const auto text = value.get<ruvia::model_string>(); text && (text->view() == "true" || text->view() == "false")) {
            return ruvia::json_value::parse(ruvia::to_json(ruvia::model_string(text->view() == "true" ? "1" : "0"))).value();
        }
    }
    return value;
}

inline std::string canonicalPointJson(std::string_view value, std::string_view dataType) {
    if (dataType != "BOOL") {
        return std::string(value);
    }
    return canonicalPointValue(ruvia::json_value::parse(value).value(), dataType).take_string();
}

// Dispatch 把 parsedStream() 的每条规范化遥测复制到五个消费者流；各消费者独立 XACK+XDEL。
inline constexpr std::string_view kHistoryStream{ "iot:v3:telemetry:history" };
inline constexpr std::string_view kLatestStream{ "iot:v3:telemetry:latest" };
inline constexpr std::string_view kAlertsStream{ "iot:v3:telemetry:alerts" };
inline constexpr std::string_view kDeliveryStream{ "iot:v3:telemetry:delivery" };
inline constexpr std::string_view kSyncStream{ "iot:v3:telemetry:sync" };
// 每条遥测 messageId 的复制回执：<prefix><messageId>，7 天过期。
inline constexpr std::string_view kFanoutReceiptPrefix{ "iot:telemetry:fanout:" };

inline constexpr std::string_view kOnlineDeadlinesBase{ "iot:v2:schedule:device:online-deadlines" };
inline constexpr std::string_view kDerivedReceiptPrefix{ "iot:derived:receipt:" };

inline std::string derivedReceiptKey(std::string_view messageId) {
    return std::string(kDerivedReceiptPrefix) + std::string(messageId);
}

} // namespace service::message::telemetry

namespace service::message::realtime {

struct Point final {
    std::string id;
    std::string name;
    std::string unit;
    bool operator==(const Point&) const = default;
};

struct Device final {
    std::string id;
    std::string code;
    std::string name;
    std::vector<Point> points;
    bool operator==(const Device&) const = default;
};

inline std::string encodePoint(const Point& point) {
    std::string value;
    value.reserve(point.id.size() + point.name.size() + point.unit.size() + 2);
    value.append(point.id);
    value.push_back('\0');
    value.append(point.name);
    value.push_back('\0');
    value.append(point.unit);
    return value;
}

inline std::optional<Point> decodePoint(std::string_view value) {
    const auto first = value.find('\0');
    if (first == std::string_view::npos) {
        return std::nullopt;
    }
    const auto second = value.find('\0', first + 1);
    if (second == std::string_view::npos) {
        return std::nullopt;
    }
    return Point{ std::string(value.substr(0, first)),
                  std::string(value.substr(first + 1, second - first - 1)),
                  std::string(value.substr(second + 1)) };
}

} // namespace service::message::realtime
