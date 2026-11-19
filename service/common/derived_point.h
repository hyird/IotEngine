#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <iterator>
#include <map>
#include <model.h>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "service/common/uuid.h"
#include "service/utils/expression.h"

namespace service::common {

// 派生点配置契约：结构解码、依赖排序与 EdgeNode 公式函数级别，不含字段业务校验（由写入方 protocol 模块负责）。
struct DerivedPoint {
    struct UnitRule {
        std::string condition;
        std::string unit;
    };

    std::string id;
    std::string name;
    std::string unit;
    std::string unitMode{ "fixed" };
    std::vector<UnitRule> unitRules;
    std::string sourceAlias;
    std::string kind;
    std::string expression;
    std::string valueType;
    std::string dataType;
    std::string rounding;
    std::vector<std::pair<std::string, std::string>> inputs;
    std::int64_t windowSeconds{};
    std::int64_t maxAgeSeconds{ 300 };
    bool visible{ true };
};

RUVIA_MODEL(DerivedPointInputConfig, RUVIA_OPTIONAL_FIELD(alias, ruvia::string), RUVIA_OPTIONAL_FIELD(pointId, ruvia::string));

RUVIA_MODEL(DerivedPointUnitRuleConfig, RUVIA_OPTIONAL_FIELD(condition, ruvia::string), RUVIA_OPTIONAL_FIELD(unit, ruvia::string));

RUVIA_MODEL(DerivedPointConfig, RUVIA_OPTIONAL_FIELD(id, ruvia::string), RUVIA_OPTIONAL_FIELD(name, ruvia::string), RUVIA_OPTIONAL_FIELD(unit, ruvia::string), RUVIA_OPTIONAL_FIELD(unitMode, ruvia::string), RUVIA_OPTIONAL_FIELD(unitRules, ruvia::array<DerivedPointUnitRuleConfig>), RUVIA_OPTIONAL_FIELD(sourceAlias, ruvia::string), RUVIA_OPTIONAL_FIELD(kind, ruvia::string), RUVIA_OPTIONAL_FIELD(expression, ruvia::string), RUVIA_OPTIONAL_FIELD(valueType, ruvia::string), RUVIA_OPTIONAL_FIELD(dataType, ruvia::string), RUVIA_OPTIONAL_FIELD(rounding, ruvia::string), RUVIA_OPTIONAL_FIELD(inputs, ruvia::array<DerivedPointInputConfig>), RUVIA_OPTIONAL_FIELD(windowSeconds, ruvia::int64), RUVIA_OPTIONAL_FIELD(maxAgeSeconds, ruvia::int64), RUVIA_OPTIONAL_FIELD(visible, ruvia::bool_value));

using DerivedScalar = std::variant<bool, std::int64_t, std::uint64_t, double>;

inline std::string_view derivedDataType(const DerivedPoint& point) {
    return point.dataType.empty() ? (point.valueType == "boolean" ? "BOOL" : "FLOAT64") : std::string_view(point.dataType);
}

inline bool derivedIntegerType(std::string_view type) {
    return type == "INT8" || type == "UINT8" || type == "INT16" || type == "UINT16" || type == "INT32" || type == "UINT32" || type == "INT64" || type == "UINT64";
}

// double 计算结果先舍入再检查半开边界，避免 INT64/UINT64 最大值转 double 后上溢。
inline DerivedScalar convertDerivedOutput(const DerivedPoint& point, double value) {
    if (!std::isfinite(value)) {
        throw std::domain_error("overflow");
    }
    const auto type = derivedDataType(point);
    if (type == "BOOL") {
        return value != 0;
    }
    if (derivedIntegerType(type)) {
        value = point.rounding == "truncate" ? std::trunc(value) : std::round(value);
        const bool unsignedType = type.starts_with("UINT");
        const int bits = type.ends_with("8") ? 8 : type.ends_with("16") ? 16
            : type.ends_with("32")                                      ? 32
                                                                        : 64;
        const double upper = std::ldexp(1.0, unsignedType ? bits : bits - 1);
        const double lower = unsignedType ? 0.0 : -upper;
        if (value < lower || value >= upper) {
            throw std::domain_error("overflow");
        }
        if (unsignedType) {
            return static_cast<std::uint64_t>(value);
        }
        return static_cast<std::int64_t>(value);
    }
    if (type == "FLOAT32") {
        // binary32 的有限最大值与溢出舍入中点。先判界，避免越界浮点转换；
        // 最大值与中点之间按最近偶数舍入回最大值，不是业务钳位。
        constexpr double maximum = 0x1.fffffep127;
        constexpr double overflowMidpoint = 0x1.ffffffp127;
        const double magnitude = std::fabs(value);
        if (magnitude >= overflowMidpoint) {
            throw std::domain_error("overflow");
        }
        value = magnitude > maximum ? std::copysign(maximum, value) : static_cast<double>(static_cast<float>(value));
    } else if (type != "FLOAT64") {
        throw std::domain_error("overflow");
    }
    return value;
}

inline std::optional<std::string> derivedOutputGap(const DerivedPoint& point, bool supported) {
    const auto type = derivedDataType(point);
    if (!supported && (type != (point.valueType == "boolean" ? "BOOL" : "FLOAT64") || !point.rounding.empty())) {
        return "派生点「" + point.name + "」的输出数据类型需要升级边缘固件至 0.3.89 或更新版本";
    }
    return std::nullopt;
}

enum class DerivedPointErrorCode {
    malformed,          // derivedPoints 不是派生点对象数组
    duplicateId,        // 派生点标识重复
    physicalIdConflict, // 派生点标识与采集点重复
    sourceIdConflict,   // 不同采集来源的点位标识重复
    unknownInput,       // 输入既不是派生点也不是采集点（含非上行点）
    cycle,              // 派生点之间存在循环依赖
};

class DerivedPointError final : public std::runtime_error {
  public:
    DerivedPointError(DerivedPointErrorCode code, std::string pointId)
        : std::runtime_error(describe(code, pointId)), code_(code), pointId_(std::move(pointId)) {}

    DerivedPointErrorCode code() const noexcept {
        return code_;
    }

    // 出错的派生点标识；malformed 时为空。
    const std::string& pointId() const noexcept {
        return pointId_;
    }

  private:
    static std::string describe(DerivedPointErrorCode code, std::string_view pointId) {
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
        return pointId.empty() ? std::string(reason) : std::string(reason) + ": " + std::string(pointId);
    }

    DerivedPointErrorCode code_;
    std::string pointId_;
};

inline std::vector<DerivedPoint> decodeDerivedPoints(const ruvia::json_value& config) {
    const auto raw = config.get<ruvia::json_value>("derivedPoints").take_value();
    if (!raw) {
        return {};
    }
    const auto decoded = raw->get<ruvia::array<DerivedPointConfig>>();
    if (!decoded) {
        throw DerivedPointError(DerivedPointErrorCode::malformed, {});
    }
    const auto text = [](const std::optional<ruvia::string>& value, std::string_view fallback = {}) {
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
        point.windowSeconds = item.get<"windowSeconds">().value_or(ruvia::int64{ 0 }).value_;
        point.maxAgeSeconds = item.get<"maxAgeSeconds">().value_or(ruvia::int64{ 300 }).value_;
        point.visible = static_cast<bool>(item.get<"visible">().value_or(ruvia::bool_value{ true }));
        if (const auto& inputs = item.get<"inputs">()) {
            for (const auto& input : *inputs) {
                point.inputs.emplace_back(text(input.get<"alias">()), text(input.get<"pointId">()));
            }
        }
        if (const auto& rules = item.get<"unitRules">()) {
            for (const auto& rule : *rules) {
                point.unitRules.push_back({ text(rule.get<"condition">()), text(rule.get<"unit">()) });
            }
        }
        points.push_back(std::move(point));
    }
    return points;
}

// EdgeNode 计算派生点的公式函数级别：能力上报写入 edge_node.capability.derivedFunctionLevel；
// 该键缺失的历史记录按 derivedPoints=true 视为级别 1。0 表示固件不支持派生点。
inline unsigned derivedFunctionLevel(const ruvia::json_value& capability) {
    if (const auto level = capability.get<ruvia::int64>("derivedFunctionLevel").take_value()) {
        return level->value_ > 0 ? static_cast<unsigned>((std::min)(level->value_, std::int64_t{ 1024 })) : 0U;
    }
    const auto supported = capability.get<ruvia::bool_value>("derivedPoints").take_value();
    return supported && static_cast<bool>(*supported) ? service::utils::Expression::kBasicFunctionLevel : 0U;
}

// 派生点公式与单位条件超出 EdgeNode 公式函数级别时的原因（指出派生点、所需函数与级别）；
// 可以计算时为空。level 为 0 时固件不支持任何派生点。
inline std::optional<std::string> derivedFunctionGap(const DerivedPoint& point, unsigned level) {
    if (level == 0) {
        return "固件尚不支持派生点";
    }
    unsigned required = service::utils::Expression::kBasicFunctionLevel;
    std::vector<std::string_view> functions;
    const auto collect = [&](std::string_view text) {
        const service::utils::Expression expression(text);
        required = (std::max)(required, expression.requiredFunctionLevel());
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
    if (required <= level) {
        return std::nullopt;
    }
    std::string names;
    for (const auto name : functions) {
        names += names.empty() ? "" : "、";
        names += name;
    }
    return "派生点「" + point.name + "」使用的 " + names + " 需要公式函数级别 " + std::to_string(required) + "，固件仅支持级别 " + std::to_string(level);
}

// 按依赖拓扑排序；设备级配置可引用其他来源的采集点和派生点。
inline std::vector<DerivedPoint> orderDerivedPoints(const ruvia::json_value& config, std::span<const ruvia::json_value> sources = {}) {
    auto points = decodeDerivedPoints(config);
    std::set<std::string, std::less<>> physical;
    // UUID 的文本大小写在数据库中表示同一个点；跨来源时必须按同一身份检查冲突。
    const auto canonicalId = [](std::string_view id) {
        std::string result(id);
        if (isUuid(id)) {
            for (auto& character : result) {
                if (character >= 'A' && character <= 'F') {
                    character = static_cast<char>(character - 'A' + 'a');
                }
            }
        }
        return result;
    };
    std::set<std::string, std::less<>> canonicalPhysical;
    const auto collectSource = [&](const ruvia::json_value& source) {
        std::set<std::string, std::less<>> sourceIds;
        std::set<std::string, std::less<>> canonicalSourceIds;
        const auto collect = [&](const ruvia::json_value& array) {
            (void)array.for_each_element([&](const ruvia::json_value& value) {
                if (const auto id = value.get<ruvia::string>("id").take_value()) {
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
                const auto direction = function.get<ruvia::string>("dir").take_value();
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
                throw DerivedPointError(DerivedPointErrorCode::sourceIdConflict, id);
            }
            canonicalSourceIds.insert(canonicalId(id));
        }
        if (!sources.empty()) {
            for (const auto& id : canonicalSourceIds) {
                if (!canonicalPhysical.insert(id).second) {
                    throw DerivedPointError(DerivedPointErrorCode::sourceIdConflict, id);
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
        const auto canonical = canonicalId(points[i].id);
        if (physical.contains(points[i].id) || (!sources.empty() && canonicalPhysical.contains(canonical))) {
            throw DerivedPointError(DerivedPointErrorCode::physicalIdConflict, points[i].id);
        }
        if (!index.emplace(points[i].id, i).second || (!sources.empty() && !canonicalDerived.insert(canonical).second)) {
            throw DerivedPointError(DerivedPointErrorCode::duplicateId, points[i].id);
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
            throw DerivedPointError(DerivedPointErrorCode::cycle, points[i].id);
        }
        visited[i] = 1;
        for (const auto& [alias, id] : points[i].inputs) {
            const auto found = index.find(id);
            if (found != index.end()) {
                self(self, found->second);
            } else if (!physical.contains(id)) {
                throw DerivedPointError(DerivedPointErrorCode::unknownInput, points[i].id);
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

} // namespace service::common
