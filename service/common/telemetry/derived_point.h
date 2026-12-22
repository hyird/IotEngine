#pragma once

#include <cstdint>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/model_json.h>

namespace service::common {

// 写入、同步依赖图与计算侧共享的派生点配置。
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

RUVIA_MODEL(DerivedPointInputConfig, RUVIA_OPTIONAL_FIELD(alias, ruvia::model_string), RUVIA_OPTIONAL_FIELD(pointId, ruvia::model_string));

RUVIA_MODEL(DerivedPointUnitRuleConfig, RUVIA_OPTIONAL_FIELD(condition, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string));

RUVIA_MODEL(DerivedPointConfig, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unitMode, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unitRules, ruvia::model_array<DerivedPointUnitRuleConfig>), RUVIA_OPTIONAL_FIELD(sourceAlias, ruvia::model_string), RUVIA_OPTIONAL_FIELD(kind, ruvia::model_string), RUVIA_OPTIONAL_FIELD(expression, ruvia::model_string), RUVIA_OPTIONAL_FIELD(valueType, ruvia::model_string), RUVIA_OPTIONAL_FIELD(dataType, ruvia::model_string), RUVIA_OPTIONAL_FIELD(rounding, ruvia::model_string), RUVIA_OPTIONAL_FIELD(inputs, ruvia::model_array<DerivedPointInputConfig>), RUVIA_OPTIONAL_FIELD(windowSeconds, std::int64_t), RUVIA_OPTIONAL_FIELD(maxAgeSeconds, std::int64_t), RUVIA_OPTIONAL_FIELD(visible, bool));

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
    DerivedPointError(DerivedPointErrorCode code, std::string pointId, std::string message)
        : std::runtime_error(std::move(message)), code_(code), pointId_(std::move(pointId)) {}

    DerivedPointErrorCode code() const noexcept {
        return code_;
    }

    // 出错的派生点标识；malformed 时为空。
    const std::string& pointId() const noexcept {
        return pointId_;
    }

  private:
    DerivedPointErrorCode code_;
    std::string pointId_;
};

struct DerivedFunctionRequirements {
    unsigned level{};
    std::string names;
};

struct DerivedPointPort final {
    std::vector<DerivedPoint> (*decode)(const ruvia::json_value&){};
    std::vector<DerivedPoint> (*order)(const ruvia::json_value&, std::span<const ruvia::json_value>){};
    bool (*integerType)(std::string_view){};
    unsigned (*functionLevel)(const ruvia::json_value&){};
    DerivedFunctionRequirements (*requirements)(const DerivedPoint&, unsigned){};
    bool (*extendedOutput)(const DerivedPoint&){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return decode && order && integerType && functionLevel && requirements && extendedOutput;
    }
};

} // namespace service::common
