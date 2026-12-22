#include <algorithm>
#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/modules/alert/alert.error.h"
#include "service/modules/alert/alert.types.h"
#include "service/modules/alert/validation/validation.internal.h"
#include "service/utils/number.h"
#include "service/utils/text.h"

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

namespace alertRequest {

namespace {

bool decimalText(std::string_view raw, bool allowNegative) {
    const auto value = service::utils::trim(raw);
    if (value.empty() || value.size() > 64) {
        return false;
    }
    std::size_t index = 0;
    if (allowNegative && value[index] == '-') {
        if (++index == value.size()) {
            return false;
        }
    }
    bool beforeDot = false, afterDot = false, dot = false;
    for (; index < value.size(); ++index) {
        const char c = value[index];
        if (c >= '0' && c <= '9') {
            if (dot) {
                afterDot = true;
            } else {
                beforeDot = true;
            }
        } else if (c == '.' && !dot) {
            dot = true;
        } else {
            return false;
        }
    }
    return beforeDot && (!dot || afterDot);
}

std::optional<std::string> scalarText(const ruvia::json_value& object, std::string_view field) {
    const auto value = object.get<ruvia::json_value>(field).take_value();
    if (!value || value->is_null()) {
        return std::nullopt;
    }
    if (value->is_string()) {
        const auto decoded = object.get<ruvia::model_string>(field).take_value();
        auto text = service::utils::trim(decoded->view());
        if (text.size() > 128) {
            service::common::fail(kInvalidRequestErrorCode, "告警条件值过长", 400);
        }
        return text;
    }
    if (value->is_number() || value->is_boolean()) {
        return service::utils::trim(value->view());
    }
    service::common::fail(kInvalidRequestErrorCode, "告警条件值必须是标量", 400);
}

std::optional<std::int64_t> integerValue(const ruvia::json_value& object, std::string_view field) {
    const auto text = scalarText(object, field);
    if (!text || text->empty()) {
        return std::nullopt;
    }
    const auto result = service::utils::parseInt64(*text);
    if (!result) {
        service::common::fail(kInvalidRequestErrorCode, "告警条件值必须是整数", 400);
    }
    return result;
}

} // namespace

void validateConditions(std::string_view raw) {
    const auto parsed = ruvia::json_value::parse(raw);
    if (!parsed.has_value()) {
        service::common::fail(kInvalidRequestErrorCode, "至少配置一个告警条件", 400);
    }
    std::size_t count = 0;
    const bool valid = parsed.value().for_each_element([&](const ruvia::json_value& value) {
        const auto condition = value.get<AlertCondition>();
        if (!condition) {
            service::common::fail(kInvalidRequestErrorCode, "告警条件字段类型无效", 400);
        }

        ++count;
        const auto type = service::utils::trim(condition->get<"type">().view());
        if (type == "offline") {
            const auto duration = integerValue(value, "duration");
            if (duration && (*duration < 1 || *duration > 86400)) {
                service::common::fail(kInvalidRequestErrorCode, "离线检测时长超出允许范围", 400);
            }
            return true;
        }
        const auto& element = condition->get<"elementKey">();
        const auto key = element ? service::utils::trim(element->view()) : "";
        if (key.empty() || key.size() > 128) {
            service::common::fail(kInvalidRequestErrorCode, "请选择告警要素", 400);
        }
        if (type == "threshold") {
            const auto& comparison = condition->get<"comparison">();
            const auto op = comparison ? service::utils::trim(comparison->view()) : "";
            if (op != ">" && op != ">=" && op != "<" && op != "<=" && op != "==" && op != "!=") {
                service::common::fail(kInvalidRequestErrorCode, "告警比较符无效", 400);
            }
            const auto threshold = scalarText(value, "value");
            if (!threshold || threshold->empty()) {
                service::common::fail(kInvalidRequestErrorCode, "告警阈值不能为空", 400);
            }
            if (op != "==" && op != "!=" && !decimalText(*threshold, true)) {
                service::common::fail(kInvalidRequestErrorCode, "告警阈值必须是数字", 400);
            }
        } else if (type == "rate_of_change") {
            const auto& requested = condition->get<"changeDirection">();
            const auto direction = requested ? service::utils::trim(requested->view()) : "any";
            if (direction != "any" && direction != "rise" && direction != "fall") {
                service::common::fail(kInvalidRequestErrorCode, "变化方向无效", 400);
            }
            const auto rate = scalarText(value, "changeRate");
            if (rate && !rate->empty() && !decimalText(*rate, false)) {
                service::common::fail(kInvalidRequestErrorCode, "变化率必须是非负数字", 400);
            }
        } else {
            service::common::fail(kInvalidRequestErrorCode, "告警条件类型无效", 400);
        }
        const auto bit = integerValue(value, "bitIndex");
        if (bit && (*bit < 0 || *bit > 62)) {
            service::common::fail(kInvalidRequestErrorCode, "位索引超出允许范围", 400);
        }
        return true;
    });
    if (!valid || count == 0) {
        service::common::fail(kInvalidRequestErrorCode, "至少配置一个告警条件", 400);
    }
}

} // namespace alertRequest

} // namespace service::alert
