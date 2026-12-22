#include <algorithm>
#include <cctype>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>

#include "service/modules/alert/alert.types.h"
#include "service/modules/alert/validation/validation.internal.h"

namespace service::alert {

std::vector<std::string> uniqueAlertIds(const ruvia::model_array<ruvia::model_string>& values) {
    std::vector<std::string> ids;
    ids.reserve(values.size());
    for (const auto& value : values) {
        ids.emplace_back(value.view());
    }
    std::ranges::sort(ids);
    ids.erase(std::unique(ids.begin(), ids.end()), ids.end());
    return ids;
}

namespace {

bool isConditionText(std::string_view text) {
    return text.empty() || (!std::isspace(static_cast<unsigned char>(text.front())) && !std::isspace(static_cast<unsigned char>(text.back())) && text.find('\0') == std::string_view::npos);
}

// 与执行器的 PostgreSQL 数值守卫一致：不接受指数、正号或缺少整数/小数部分的写法。
bool decimalText(std::string_view text, bool allowNegative) {
    if (text.size() > 64) {
        return false;
    }
    if (allowNegative && text.starts_with('-')) {
        text.remove_prefix(1);
    }
    constexpr std::string_view digits = "0123456789";
    const auto dot = text.find_first_not_of(digits);
    return !text.empty() && (dot == std::string_view::npos || (dot > 0 && text[dot] == '.' && dot + 1 < text.size() && text.find_first_not_of(digits, dot + 1) == std::string_view::npos));
}

void validateScalar(const ruvia::json_value& value, std::string_view field, ruvia::model_issue_sink& issues, auto check) {
    const auto decoded = value.is_string() ? value.get<ruvia::model_string>() : std::nullopt;
    if (!decoded && !value.is_number() && !value.is_boolean()) {
        issues.add(field, "invalid_type", "告警条件值必须是标量");
        return;
    }
    const auto text = decoded ? decoded->view() : value.view();
    if (text.size() > 128) {
        issues.add(field, "too_big", "告警条件值过长");
    } else if (decoded && !isConditionText(text)) {
        issues.add(field, "invalid_format", "告警条件值不能包含空字符或首尾空白");
    } else {
        check(text);
    }
}

void validateBit(const std::optional<ruvia::json_value>& bit, ruvia::model_issue_sink& issues) {
    if (bit) {
        validateScalar(*bit, "bitIndex", issues, [&](std::string_view text) {
            const auto index = ruvia::parse_integer<std::uint32_t>(text);
            if (!index || (text.size() > 1 && text.front() == '0')) {
                issues.add("bitIndex", "invalid_format", "告警条件值必须是整数");
            } else {
                issues.range(*index, "bitIndex", 0, 62, "位索引超出允许范围");
            }
        });
    }
}

} // namespace

bool isAlertElementKey(const ruvia::model_string& value) {
    const auto key = value.view();
    return !key.empty() && key.size() <= 128 && isConditionText(key);
}

void validateCondition(const OfflineCondition& condition, ruvia::model_issue_sink& issues) {
    if (const auto& duration = condition.get<"duration">()) {
        validateScalar(*duration, "duration", issues, [&](std::string_view text) {
            const auto seconds = ruvia::parse_integer<std::uint32_t>(text);
            if (!seconds || text.size() > 10) {
                issues.add("duration", "invalid_format", "告警条件值必须是整数");
            } else {
                issues.range(*seconds, "duration", 1, 86400, "离线检测时长超出允许范围");
            }
        });
    }
}

void validateCondition(const ThresholdCondition& condition, ruvia::model_issue_sink& issues) {
    const auto op = condition.get<"comparison">().view();
    validateScalar(condition.get<"value">(), "value", issues, [&](std::string_view text) {
        if (text.empty()) {
            issues.add("value", "required", "告警阈值不能为空");
        } else if (op != "==" && op != "!=" && !decimalText(text, true)) {
            issues.add("value", "invalid_format", "告警阈值必须是数字");
        }
    });
    validateBit(condition.get<"bitIndex">(), issues);
}

void validateCondition(const RateOfChangeCondition& condition, ruvia::model_issue_sink& issues) {
    if (const auto& rate = condition.get<"changeRate">()) {
        validateScalar(*rate, "changeRate", issues, [&](std::string_view text) {
            if (!text.empty() && !decimalText(text, false)) {
                issues.add("changeRate", "invalid_format", "变化率必须是非负数字");
            }
        });
    }
    validateBit(condition.get<"bitIndex">(), issues);
}

} // namespace service::alert
