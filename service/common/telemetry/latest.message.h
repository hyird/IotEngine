#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_json.h>

#include "service/common/telemetry/frame.message.h"
#include "service/common/telemetry/telemetry.message.h"

namespace service::message::telemetry {

// 目录决定可见点、控制能力与输出类型；取值引用来源帧。读者持有不可变快照，增量只替换受影响的点。
struct LatestPoint final {
    std::string id;
    std::string configuredName;
    std::string configuredUnit;
    std::string configuredType;
    std::string group;
    std::string encode;
    std::int64_t decimals{ -1 };
    bool writable{};
    bool derived{};
    bool conditionalUnit{};
    bool configuredVisible{ true };
    Reading reading;

    [[nodiscard]] std::string_view name() const {
        if (!configuredName.empty()) {
            return configuredName;
        }
        return reading && !reading.point().get<"name">().empty() ? reading.point().get<"name">().view() : std::string_view(id);
    }

    [[nodiscard]] std::string_view unit() const {
        return reading && (conditionalUnit || configuredUnit.empty()) ? reading.point().get<"unit">().view() : std::string_view(configuredUnit);
    }

    [[nodiscard]] std::string_view dataType() const {
        return reading && configuredType.empty() ? reading.dataType() : std::string_view(configuredType);
    }

    [[nodiscard]] bool visible() const {
        return configuredVisible && (!reading || reading.visible());
    }
};

inline ruvia::model_string latestPointText(const LatestPoint& point) {
    if (!point.reading || point.reading.missing()) {
        return ruvia::model_string("-");
    }
    const auto token = point.reading.value();
    if (token.front() != '"') {
        return ruvia::model_string(canonicalPointText(token, point.dataType()));
    }
    const auto value = ruvia::json_value::parse(token).value();
    auto text = value.get<ruvia::model_string>().value();
    if (point.dataType() == "BOOL") {
        return ruvia::model_string(canonicalPointText(text.view(), "BOOL"));
    }
    return text;
}

inline ruvia::json_value latestPointValue(const LatestPoint& point) {
    return point.reading ? canonicalPointValue(ruvia::json_value::parse(point.reading.value()).value(), point.dataType()) : ruvia::json_value{};
}

struct LiveDevice final {
    std::int64_t lastReportAtMs{};
    std::int64_t onlineUntilMs{};
    std::vector<LatestPoint> points;
    std::map<std::string, std::size_t, std::less<>> positions;

    [[nodiscard]] const LatestPoint* find(std::string_view id) const& {
        const auto it = positions.find(id);
        return it == positions.end() ? nullptr : &points[it->second];
    }

    [[nodiscard]] bool online(std::int64_t nowMs) const {
        return lastReportAtMs > 0 && nowMs < onlineUntilMs;
    }
};

// 与输入设备一一对应，重复 ID 共享快照，已删除的设备没有快照。
using LiveBatch = std::vector<std::shared_ptr<const LiveDevice>>;

} // namespace service::message::telemetry
