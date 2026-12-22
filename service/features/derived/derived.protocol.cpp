#include "service/features/derived/derived.protocol.h"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <iterator>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

#include "service/utils/json.h"

namespace service::derived {

using common::DerivedFunctionRequirements;
using common::DerivedPoint;
using common::DerivedPointErrorCode;

namespace {

constexpr std::string_view defaultDerivedDataType(std::string_view valueType) {
    return valueType == "boolean" ? "BOOL" : "FLOAT64";
}

common::DerivedPointError pointError(DerivedPointErrorCode code, std::string pointId) {
    std::string_view reason;
    switch (code) {
        case DerivedPointErrorCode::malformed:
            reason = "malformed derived points";
            break;
        case DerivedPointErrorCode::duplicateId:
            reason = "duplicate derived point id";
            break;
        case DerivedPointErrorCode::physicalIdConflict:
            reason = "derived point id conflicts with a collected point";
            break;
        case DerivedPointErrorCode::sourceIdConflict:
            reason = "collected point id is shared by multiple sources";
            break;
        case DerivedPointErrorCode::unknownInput:
            reason = "derived point input is not an uplink point";
            break;
        case DerivedPointErrorCode::cycle:
            reason = "derived point dependency cycle";
            break;
    }
    auto message = pointId.empty() ? std::string(reason) : std::string(reason) + ": " + pointId;
    return { code, std::move(pointId), std::move(message) };
}

std::vector<DerivedPoint> decodeDerivedPoints(const ruvia::json_value& config) {
    const auto raw = config.get<ruvia::json_value>("derivedPoints").take_value();
    if (!raw) {
        return {};
    }
    const auto decoded = raw->get<ruvia::model_array<common::DerivedPointConfig>>();
    if (!decoded) {
        throw pointError(DerivedPointErrorCode::malformed, {});
    }
    const auto text = [](const std::optional<ruvia::model_string>& value, std::string_view fallback = {}) {
        return value ? std::string(value->view()) : std::string(fallback);
    };
    std::vector<DerivedPoint> points;
    points.reserve(decoded->size());
    for (const auto& item : *decoded) {
        DerivedPoint point;
        point.id = text(item.get<"id">());
        point.name = text(item.get<"name">());
        point.unit = text(item.get<"unit">());
        point.unitMode = text(item.get<"unitMode">(), "fixed");
        point.kind = text(item.get<"kind">());
        point.valueType = text(item.get<"valueType">());
        point.dataType = text(item.get<"dataType">());
        point.rounding = text(item.get<"rounding">());
        point.expression = text(item.get<"expression">());
        // sourceAlias 只对窗口计算有意义，公式派生点不携带。
        if (point.kind != "expression") {
            point.sourceAlias = text(item.get<"sourceAlias">());
        }
        point.windowSeconds = item.get<"windowSeconds">().value_or(0);
        point.maxAgeSeconds = item.get<"maxAgeSeconds">().value_or(300);
        point.visible = item.get<"visible">().value_or(true);
        if (const auto& inputs = item.get<"inputs">()) {
            point.inputs.reserve(inputs->size());
            for (const auto& input : *inputs) {
                point.inputs.emplace_back(text(input.get<"alias">()), text(input.get<"pointId">()));
            }
        }
        if (const auto& rules = item.get<"unitRules">()) {
            point.unitRules.reserve(rules->size());
            for (const auto& rule : *rules) {
                point.unitRules.push_back({ text(rule.get<"condition">()), text(rule.get<"unit">()) });
            }
        }
        points.push_back(std::move(point));
    }
    return points;
}

} // namespace

std::string_view derivedDataType(const DerivedPoint& point) {
    return point.dataType.empty() ? defaultDerivedDataType(point.valueType) : std::string_view(point.dataType);
}

bool derivedIntegerType(std::string_view type) {
    return type == "INT8" || type == "UINT8" || type == "INT16" || type == "UINT16" || type == "INT32" || type == "UINT32" || type == "INT64" || type == "UINT64";
}

// 旧协议仅用 boolean_result 表达 BOOL / FLOAT64，不能表示其余类型或整数舍入方式。
bool hasExtendedDerivedOutput(const DerivedPoint& point) {
    return derivedDataType(point) != defaultDerivedDataType(point.valueType) || !point.rounding.empty();
}

// EdgeNode 计算派生点的公式函数级别：能力上报写入 edge_node.capability.derivedFunctionLevel；
// 该键缺失的历史记录按 derivedPoints=true 视为级别 1。0 表示固件不支持派生点。
unsigned derivedFunctionLevel(const ruvia::json_value& capability) {
    if (const auto level = capability.get<std::int64_t>("derivedFunctionLevel").take_value()) {
        return *level > 0 ? static_cast<unsigned>((std::min)(*level, std::int64_t{ 1024 })) : 0U;
    }
    const auto supported = capability.get<bool>("derivedPoints").take_value();
    return supported.value_or(false) ? service::utils::Expression::kBasicFunctionLevel : 0U;
}

// 汇总公式与单位条件的最低函数级别，以及高于指定级别的函数名（按出现顺序去重）。
DerivedFunctionRequirements derivedFunctionRequirements(const DerivedPoint& point, unsigned level) {
    DerivedFunctionRequirements required{ .level = utils::Expression::kBasicFunctionLevel };
    std::vector<std::string_view> functions;
    const auto collect = [&](std::string_view text) {
        const service::utils::Expression expression(text);
        required.level = (std::max)(required.level, expression.requiredFunctionLevel());
        for (const auto name : expression.functionsAbove(level)) {
            if (std::find(functions.begin(), functions.end(), name) == functions.end()) {
                functions.push_back(name);
            }
        }
    };
    if (point.kind == "expression") {
        collect(point.expression);
    }
    for (const auto& rule : point.unitRules) {
        collect(rule.condition);
    }
    for (const auto name : functions) {
        if (!required.names.empty()) {
            required.names += "、";
        }
        required.names += name;
    }
    return required;
}

// 按依赖拓扑排序；设备级配置可引用其他来源的采集点和派生点。
std::vector<DerivedPoint> orderDerivedPoints(const ruvia::json_value& config, std::span<const ruvia::json_value> sources) {
    auto points = decodeDerivedPoints(config);
    std::set<std::string, std::less<>> physical;
    // UUID 的文本大小写在数据库中表示同一个点；跨来源时必须按同一身份检查冲突。
    const auto canonicalId = [](std::string_view id) {
        const auto parsed = ruvia::uuid::try_parse(id);
        return parsed ? parsed->to_string() : std::string(id);
    };
    std::set<std::string, std::less<>> canonicalPhysical;
    const auto collectSource = [&](const ruvia::json_value& source) {
        std::set<std::string, std::less<>> sourceIds;
        std::set<std::string, std::less<>> canonicalSourceIds;
        const auto collect = [&](const ruvia::json_value& array) {
            (void)array.for_each_element([&](const ruvia::json_value& value) {
                if (const auto id = value.get<ruvia::model_string>("id").take_value()) {
                    sourceIds.emplace(id->view());
                }
                return true;
            });
        };
        for (auto name : { "registers", "areas", "points" }) {
            if (auto array = source.get<ruvia::json_value>(name).take_value()) {
                collect(*array);
            }
        }
        if (const auto functions = source.get<ruvia::json_value>("funcs").take_value()) {
            (void)functions->for_each_element([&](const ruvia::json_value& function) {
                const auto direction = function.get<ruvia::model_string>("dir").take_value();
                if (direction && direction->view() == "UP") {
                    if (auto elements = function.get<ruvia::json_value>("elements").take_value()) {
                        collect(*elements);
                    }
                }
                return true;
            });
        }
        for (const auto& id : sourceIds) {
            if (!physical.insert(id).second) {
                throw pointError(DerivedPointErrorCode::sourceIdConflict, id);
            }
            if (!sources.empty()) {
                canonicalSourceIds.insert(canonicalId(id));
            }
        }
        if (!sources.empty()) {
            for (const auto& id : canonicalSourceIds) {
                if (!canonicalPhysical.insert(id).second) {
                    throw pointError(DerivedPointErrorCode::sourceIdConflict, id);
                }
            }
        }
    };
    collectSource(config);
    for (const auto& source : sources) {
        collectSource(source);
        auto sourcePoints = decodeDerivedPoints(source);
        points.insert(points.end(), std::make_move_iterator(sourcePoints.begin()), std::make_move_iterator(sourcePoints.end()));
    }
    std::map<std::string, std::size_t, std::less<>> index;
    std::set<std::string, std::less<>> canonicalDerived;
    for (std::size_t i = 0; i < points.size(); ++i) {
        const auto canonical = sources.empty() ? std::string{} : canonicalId(points[i].id);
        if (physical.contains(points[i].id) || (!sources.empty() && canonicalPhysical.contains(canonical))) {
            throw pointError(DerivedPointErrorCode::physicalIdConflict, points[i].id);
        }
        if (!index.emplace(points[i].id, i).second || (!sources.empty() && !canonicalDerived.insert(canonical).second)) {
            throw pointError(DerivedPointErrorCode::duplicateId, points[i].id);
        }
    }
    std::vector<DerivedPoint> ordered;
    ordered.reserve(points.size());
    std::vector<unsigned> visited(points.size());
    const auto visit = [&](auto&& self, std::size_t i) -> void {
        if (visited[i] == 2) {
            return;
        }
        if (visited[i] == 1) {
            throw pointError(DerivedPointErrorCode::cycle, points[i].id);
        }
        visited[i] = 1;
        for (const auto& [alias, id] : points[i].inputs) {
            const auto found = index.find(id);
            if (found != index.end()) {
                self(self, found->second);
            } else if (!physical.contains(id)) {
                throw pointError(DerivedPointErrorCode::unknownInput, points[i].id);
            }
        }
        visited[i] = 2;
        ordered.push_back(std::move(points[i]));
    };
    for (std::size_t i = 0; i < points.size(); ++i) {
        visit(visit, i);
    }
    return ordered;
}

common::DerivedPointPort pointPort() {
    return { .decode = decodeDerivedPoints, .order = orderDerivedPoints, .integerType = derivedIntegerType, .functionLevel = derivedFunctionLevel, .requirements = derivedFunctionRequirements, .extendedOutput = hasExtendedDerivedOutput };
}

std::string StateCodec::encode(const State& state) {
    std::string result = "{\"latest\":{";
    bool first = true;
    common::DerivedPoint definition;
    definition.valueType = "number";
    for (const auto& [id, sample] : state.latest) {
        if (!first) {
            result += ',';
        }
        first = false;
        auto point = Calculation::pointJson(definition, sample);
        if (sample.scalar) {
            point.pop_back();
            point += ",\"scalarType\":" + std::to_string(sample.scalar->index()) + '}';
        }
        result += utils::jsonQuoted(id) + ':' + point;
    }
    result += "},\"windows\":{";
    first = true;
    for (const auto& [id, window] : state.windows) {
        if (!first) {
            result += ',';
        }
        first = false;
        result += utils::jsonQuoted(id) + ":{\"unit\":" + utils::jsonQuoted(window.unit) + ",\"overflowUntil\":" + std::to_string(window.overflowUntil) + ",\"samples\":[";
        bool firstSample = true;
        for (const auto& [at, value] : window.samples) {
            if (!firstSample) {
                result += ',';
            }
            firstSample = false;
            result += Calculation::pointJson(definition, Sample{ value, "", at, "good" });
        }
        result += "]}";
    }
    return result + "}}";
}

Sample StateCodec::sample(const ruvia::json_value& value, std::int64_t timestamp) {
    Sample result;
    result.at = timestamp;
    if (const auto at = value.get<std::int64_t>("sample_time_ms").take_value()) {
        result.at = *at;
    }
    if (const auto number = value.get<double>("value").take_value(); number && std::isfinite(*number)) {
        result.value = *number;
    } else if (const auto boolean = value.get<bool>("value").take_value()) {
        result.value = *boolean ? 1 : 0;
    }
    // 保留整数的精确 JSON 表示；链式公式仍按既有 double 精度计算。
    if (const auto signedValue = value.get<std::int64_t>("value").take_value()) {
        result.scalar = *signedValue;
    } else if (const auto unsignedValue = value.get<std::uint64_t>("value").take_value()) {
        result.scalar = *unsignedValue;
    } else if (const auto boolean = value.get<bool>("value").take_value()) {
        result.scalar = *boolean;
    } else if (result.value) {
        result.scalar = *result.value;
    }
    if (const auto type = value.get<std::int64_t>("scalarType").take_value(); type && result.value) {
        if (*type == 2) {
            if (const auto integer = value.get<std::uint64_t>("value").take_value()) {
                result.scalar = *integer;
            }
        } else if (*type == 3) {
            result.scalar = *result.value;
        }
    }
    if (const auto unit = value.get<ruvia::model_string>("unit").take_value()) {
        result.unit = unit->view();
    }
    result.quality = result.value ? "good" : "missing";
    if (const auto quality = value.get<ruvia::model_string>("quality").take_value()) {
        result.quality = quality->view();
    }
    return result;
}

State StateCodec::decode(std::string_view wire) {
    State state;
    if (wire.empty()) {
        return state;
    }
    const auto parsedValue = ruvia::json_value::parse(wire);
    if (!parsedValue.has_value()) {
        throw std::invalid_argument("invalid derived state");
    }
    const auto& value = parsedValue.value();

    if (const auto latest = value.get<ruvia::json_value>("latest").take_value()) {
        (void)latest->for_each_field([&](std::string_view id, const ruvia::json_value& raw) {
            state.latest[std::string(id)] = StateCodec::sample(raw, 0);
            return true;
        });
    }
    if (const auto windows = value.get<ruvia::json_value>("windows").take_value()) {
        (void)windows->for_each_field([&](std::string_view id, const ruvia::json_value& item) {
            auto& window = state.windows[std::string(id)];
            if (const auto unit = item.get<ruvia::model_string>("unit").take_value()) {
                window.unit = unit->view();
            }
            if (const auto overflow = item.get<std::int64_t>("overflowUntil").take_value()) {
                window.overflowUntil = *overflow;
            }
            if (const auto samples = item.get<ruvia::json_value>("samples").take_value()) {
                (void)samples->for_each_element([&](const ruvia::json_value& point) {
                    const auto parsed = StateCodec::sample(point, 0);
                    if (parsed.value) {
                        window.samples.emplace_back(parsed.at, *parsed.value);
                    }
                    if (window.samples.size() > 4096) {
                        throw std::runtime_error("derived window capacity exceeded");
                    }
                    return true;
                });
            }
            return true;
        });
    }
    return state;
}

} // namespace service::derived
