#pragma once

#include <algorithm>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

#include "service/common/telemetry/telemetry.message.h"

namespace service::message::telemetry {

// 规范化遥测中的点位按 ID 编址；各协议额外的历史字段不参与实时投影或图片投递。
RUVIA_MODEL(ReportedPoint, RUVIA_OPTIONAL_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(type, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(dataType, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(visible, bool, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(quality, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(derived, bool), RUVIA_OPTIONAL_FIELD(value_text, ruvia::model_string, RUVIA_NULLABLE));
RUVIA_MODEL(ReportedValues, RUVIA_REQUIRED_FIELD(values, ruvia::model_map<ReportedPoint>));

// Redis 最新点：投影和首报可能只提供部分字段。只有测量值的 JSON 类型由点位决定。
RUVIA_MODEL(LatestPoint, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(dataType, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(access, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(visible, bool, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(quality, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(group, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(encode, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(scale, double, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(decimals, std::int64_t, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(sort, std::int64_t, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(protocol, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(observedAt, std::int64_t, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(sequence, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(updatedAt, std::int64_t, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(source, ruvia::model_string, RUVIA_NULLABLE));

inline ruvia::model_string latestPointText(const LatestPoint& point) {
    const auto& value = point.get<"value">();
    if (!value || value->is_null()) {
        return ruvia::model_string("-");
    }
    const auto& type = point.get<"dataType">();
    if (value->is_string()) {
        auto text = value->get<ruvia::model_string>().value();
        if (type && type->view() == "BOOL") {
            return ruvia::model_string(canonicalPointText(text.view(), "BOOL"));
        }
        return text;
    }
    return ruvia::model_string(canonicalPointText(value->view(), type ? type->view() : std::string_view{}));
}

inline ruvia::json_value takeLatestPointValue(LatestPoint&& point) {
    const auto& type = point.get<"dataType">();
    auto value = std::move(point).take<"value">();
    return value ? canonicalPointValue(std::move(*value), type ? type->view() : std::string_view{}) : ruvia::json_value{};
}

// _element_ids 缺失时尚未下发目录；已下发的空目录不能回退到缓存中的历史点。
struct LatestPoints final {
    using Points = std::map<std::string, LatestPoint, std::less<>>;
    std::optional<ruvia::model_map<bool>> configured;
    Points points;

    bool add(std::string_view field, std::string_view raw) {
        if (field == "_element_ids") {
            auto ids = ruvia::parse_json<ruvia::model_map<bool>>(raw);
            if (!ids) {
                throw std::invalid_argument("invalid latest values configuration");
            }
            configured.emplace(std::move(*ids));
        } else if (!field.empty() && field.front() != '_') {
            auto point = ruvia::parse_json<LatestPoint>(raw);
            if (!point) {
                return false;
            }
            auto id = std::move(*point).take<"id">();
            points.insert_or_assign(id ? std::move(*id).take_string() : std::string(field), std::move(*point));
        }
        return true;
    }

    std::vector<Points::value_type*> ordered() & {
        std::vector<Points::value_type*> result;
        result.reserve(points.size());
        for (auto& entry : points) {
            if (!configured || (!entry.first.empty() && configured->contains(entry.first))) {
                result.push_back(&entry);
            }
        }
        std::ranges::sort(result, [](const auto* left, const auto* right) {
            const auto lhs = left->second.template get<"sort">().value_or(0);
            const auto rhs = right->second.template get<"sort">().value_or(0);
            return lhs != rhs ? lhs < rhs : left->first < right->first;
        });
        return result;
    }
};

} // namespace service::message::telemetry
