#pragma once

#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

namespace service::message::telemetry {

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
        if (value.is_boolean()) {
            return ruvia::json_value::from(value.view() == "true" ? 1 : 0);
        }
        if (const auto text = value.get<std::string>(); text && (*text == "true" || *text == "false")) {
            return ruvia::json_value::from(*text == "true" ? "1" : "0");
        }
    }
    return value;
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

} // namespace service::message::realtime
