#pragma once

#include <array>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <ruvia/web/model.h>

#include "service/utils/crypto.h"
#include "service/utils/expression.h"
#include "service/utils/text.h"

namespace service::sync {

// 一条启用规则在本次样本处理中的定义；表达式、死区与修订时间在规则行锁内重新读取。
struct Rule {
    std::string id;
    std::string sourceDeviceId;
    std::string sourcePointId;
    std::string targetDeviceId;
    std::string targetPointId;
};

struct RuleDefinition {
    std::string expression;
    double deadband{};
    std::string revision;
};

// 源点位的一次有效取值：数值（含布尔 1/0 与严格数值文本）或文本；text 为状态表中保存的规范文本。
struct SourceValue {
    std::string text;
    std::optional<double> number;
};

// 状态表中最近已处理样本的身份；observedAtMs 为 0 表示尚未处理任何样本。
struct ProcessedSample {
    std::int64_t observedAtMs{};
    std::string messageId;
};

inline std::string formatNumber(double value) {
    if (value == 0) {
        return "0";
    }
    std::array<char, 64> buffer{};
    const auto [end, error] = std::to_chars(buffer.data(), buffer.data() + buffer.size(), value);
    if (error != std::errc{}) {
        throw std::invalid_argument("数值无法格式化");
    }
    return std::string(buffer.data(), end);
}

inline std::optional<double> parseNumber(std::string_view raw) {
    const auto text = service::utils::trim(raw);
    if (text.empty()) {
        return std::nullopt;
    }
    if (text == "true") {
        return 1.0;
    }
    if (text == "false") {
        return 0.0;
    }
    double value{};
    const auto* begin = text.data();
    if (*begin == '+') {
        ++begin;
    }
    const auto [end, error] = std::from_chars(begin, text.data() + text.size(), value);
    if (error != std::errc{} || end != text.data() + text.size() || !std::isfinite(value)) {
        return std::nullopt;
    }
    return value;
}

inline SourceValue sourceValueFromText(std::string_view text) {
    if (const auto number = parseNumber(text)) {
        return SourceValue{ formatNumber(*number), number };
    }
    return SourceValue{ std::string(text), std::nullopt };
}

// 从规范化遥测的 {"values":{点位 ID:{"value":...}}} 中取源点位值；缺失、null 或非标量值不是有效样本。
inline std::optional<SourceValue> sourceValue(std::string_view valuesJson, std::string_view pointId) {
    const auto root = ruvia::json_value::parse(valuesJson);
    const auto values = root.get<ruvia::json_value>("values");
    if (!values || !values->is_object()) {
        return std::nullopt;
    }
    const auto point = values->get<ruvia::json_value>(pointId);
    if (!point) {
        return std::nullopt;
    }
    const auto scalar = [](const ruvia::json_value& holder, std::string_view field) -> std::optional<SourceValue> {
        const auto value = holder.get<ruvia::json_value>(field);
        if (!value || value->is_null()) {
            return std::nullopt;
        }
        if (value->is_boolean()) {
            const bool flag = static_cast<bool>(*holder.get<ruvia::bool_value>(field));
            return SourceValue{ flag ? "1" : "0", flag ? 1.0 : 0.0 };
        }
        if (value->is_number()) {
            return sourceValueFromText(value->view());
        }
        if (value->is_string()) {
            return sourceValueFromText(holder.get<ruvia::string>(field)->view());
        }
        return std::nullopt;
    };
    if (point->is_object()) {
        return scalar(*point, "value");
    }
    if (point->is_null() || point->is_array()) {
        return std::nullopt;
    }
    return scalar(*values, pointId);
}

// 迟到或重放判定：(观测时间, 消息 ID) 不新于已处理样本时跳过。
inline bool newerThan(const ProcessedSample& processed, std::int64_t observedAtMs, std::string_view messageId) {
    if (processed.observedAtMs == 0 && processed.messageId.empty()) {
        return true;
    }
    return observedAtMs > processed.observedAtMs || (observedAtMs == processed.observedAtMs && messageId > processed.messageId);
}

// 相对上次已同步源值的变化判定：数值按死区（0 表示任何变化），非数值按文本不等；无基线时总是同步。
inline bool changedBeyondDeadband(const std::optional<std::string>& synced, const SourceValue& next, double deadband) {
    if (!synced) {
        return true;
    }
    const auto previous = parseNumber(*synced);
    if (previous && next.number) {
        const auto delta = std::abs(*next.number - *previous);
        return deadband == 0 ? delta != 0 : delta > deadband;
    }
    return *synced != next.text;
}

// 规则公式：可解析且唯一变量为 x。
inline service::utils::Expression ruleExpression(std::string_view text) {
    service::utils::Expression expression(text);
    if (expression.variables().size() != 1 || expression.variables().front() != "x") {
        throw std::invalid_argument("公式必须且只能引用变量 x");
    }
    return expression;
}

namespace detail {

struct IntegerRange {
    std::string_view type;
    double minimum;
    double maximum;
};

inline constexpr std::array<IntegerRange, 8> kIntegerRanges{ {
    { "INT8", -128.0, 127.0 },
    { "UINT8", 0.0, 255.0 },
    { "INT16", -32768.0, 32767.0 },
    { "UINT16", 0.0, 65535.0 },
    { "INT32", -2147483648.0, 2147483647.0 },
    { "UINT32", 0.0, 4294967295.0 },
    { "INT64", -9223372036854775808.0, 9223372036854774784.0 },
    { "UINT64", 0.0, 18446744073709549568.0 },
} };

inline std::string formatTarget(double value, std::string_view dataType) {
    if (!std::isfinite(value)) {
        throw std::invalid_argument("计算结果不是有限数值");
    }
    if (dataType == "BOOL") {
        return value != 0 ? "1" : "0";
    }
    for (const auto& range : kIntegerRanges) {
        if (range.type != dataType) {
            continue;
        }
        const auto rounded = std::round(value);
        if (rounded < range.minimum || rounded > range.maximum) {
            throw std::invalid_argument("计算结果超出目标点位 " + std::string(dataType) + " 的取值范围");
        }
        if (range.minimum < 0) {
            return std::to_string(static_cast<std::int64_t>(rounded));
        }
        return std::to_string(static_cast<std::uint64_t>(rounded));
    }
    if (dataType == "FLOAT32" || dataType == "FLOAT") {
        const auto narrowed = static_cast<float>(value);
        if (!std::isfinite(narrowed)) {
            throw std::invalid_argument("计算结果超出目标点位 " + std::string(dataType) + " 的取值范围");
        }
        if (narrowed == 0) {
            return "0";
        }
        std::array<char, 64> buffer{};
        const auto [end, error] = std::to_chars(buffer.data(), buffer.data() + buffer.size(), narrowed);
        if (error != std::errc{}) {
            throw std::invalid_argument("数值无法格式化");
        }
        return std::string(buffer.data(), end);
    }
    return formatNumber(value);
}

} // namespace detail

// 公式求值并按目标点位数据类型生成写入值（布尔为 1/0，整数四舍五入并校验范围）。
// 非数值源值只允许以恒等公式 x 原样写入 STRING 点位。
inline std::string targetValue(const service::utils::Expression& expression, std::string_view expressionText, const SourceValue& source, std::string_view targetDataType) {
    if (!source.number) {
        if (service::utils::trim(expressionText) != "x" || targetDataType != "STRING") {
            throw std::invalid_argument("源值不是数值，只能以公式 x 写入字符串点位");
        }
        if (source.text.empty() || source.text.size() > 4096) {
            throw std::invalid_argument("写入值长度必须在 1 - 4096 之间");
        }
        return source.text;
    }
    double result{};
    try {
        result = expression.evaluate([&source](std::string_view) {
            return *source.number;
        });
    } catch (const std::domain_error& error) {
        throw std::invalid_argument(std::string("公式计算失败：") + error.what());
    }
    return detail::formatTarget(result, targetDataType);
}

// 由规则、规则修订与源消息确定的命令幂等键（UUID 形式）；同一样本重放得到同一指令请求。
inline std::string idempotencyKey(std::string_view ruleId, std::string_view revision, std::string_view messageId) {
    const auto hash = service::utils::sha256("data-sync:" + std::string(ruleId) + ":" + std::string(revision) + ":" + std::string(messageId));
    return hash.substr(0, 8) + '-' + hash.substr(8, 4) + "-5" + hash.substr(13, 3) + "-8" + hash.substr(17, 3) + '-' + hash.substr(20, 12);
}

inline std::string commandActor(std::string_view ruleId) {
    return "data-sync:" + std::string(ruleId);
}

} // namespace service::sync
