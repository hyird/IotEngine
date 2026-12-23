#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

#include "service/common/telemetry/telemetry.message.h"

namespace service::message::telemetry {

// 规范化遥测中的点位按 ID 编址；各协议额外的历史字段不参与实时投影或图片投递。
RUVIA_MODEL(ReportedPoint, RUVIA_OPTIONAL_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(type, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(dataType, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(visible, bool, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(quality, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(derived, bool), RUVIA_OPTIONAL_FIELD(value_text, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(value_type, ruvia::model_string, RUVIA_NULLABLE));
RUVIA_MODEL(ReportedValues, RUVIA_REQUIRED_FIELD(values, ruvia::model_map<ReportedPoint>), RUVIA_OPTIONAL_FIELD(function_code, ruvia::json_value, RUVIA_NULLABLE));

// 目录决定可见点、控制能力与输出类型。读者持有不可变快照；增量只替换受影响的采样。
struct LiveReading final {
    std::int64_t at{};
    std::string sequence;
    std::string recordId;
    ruvia::json_value value;
    std::string exactText;
    std::string quality;
    std::string source;
    std::string name;
    std::string dataType;
    std::string unit;
    bool visible{ true };
};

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
    std::shared_ptr<const LiveReading> reading;

    [[nodiscard]] const std::string& name() const& {
        if (!configuredName.empty()) {
            return configuredName;
        }
        return reading && !reading->name.empty() ? reading->name : id;
    }

    [[nodiscard]] const std::string& unit() const& {
        return reading && (conditionalUnit || configuredUnit.empty()) ? reading->unit : configuredUnit;
    }

    [[nodiscard]] const std::string& dataType() const& {
        return reading && configuredType.empty() ? reading->dataType : configuredType;
    }

    [[nodiscard]] bool visible() const {
        return configuredVisible && (!reading || reading->visible);
    }
};

inline ruvia::model_string latestPointText(const LatestPoint& point) {
    if (!point.reading || point.reading->value.is_null()) {
        return ruvia::model_string("-");
    }
    const auto& value = point.reading->value;
    if (value.is_string()) {
        auto text = value.get<ruvia::model_string>().value();
        if (point.dataType() == "BOOL") {
            return ruvia::model_string(canonicalPointText(text.view(), "BOOL"));
        }
        return text;
    }
    if (value.is_number() && !point.reading->exactText.empty()) {
        return ruvia::model_string(point.reading->exactText);
    }
    return ruvia::model_string(canonicalPointText(value.view(), point.dataType()));
}

inline ruvia::json_value latestPointValue(const LatestPoint& point) {
    return point.reading ? canonicalPointValue(point.reading->value.clone(), point.dataType()) : ruvia::json_value{};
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
