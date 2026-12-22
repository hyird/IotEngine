#pragma once

#include <algorithm>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
#include "service/utils/text.h"

namespace service::alert {

inline constexpr auto kDefaultSeverity = RUVIA_DEFAULT("warning"){};
inline constexpr auto kDefaultLogic = RUVIA_DEFAULT("and"){};
inline constexpr auto kDefaultSilenceDuration = RUVIA_DEFAULT(300){};
inline constexpr auto kDefaultRecoveryCondition = RUVIA_DEFAULT("reverse"){};
inline constexpr auto kDefaultRecoveryWaitSeconds = RUVIA_DEFAULT(60){};
inline constexpr auto kDefaultStatus = RUVIA_DEFAULT("enabled"){};
inline constexpr auto kDefaultRemark = RUVIA_DEFAULT(""){};
inline constexpr auto kDefaultCategory = RUVIA_DEFAULT(""){};
inline constexpr auto kDefaultDescription = RUVIA_DEFAULT(""){};
inline constexpr auto kDefaultProtocolConfigId = RUVIA_DEFAULT(""){};
inline constexpr auto kDefaultPage = RUVIA_DEFAULT(1){};
inline constexpr auto kDefaultPageSize = RUVIA_DEFAULT(20){};

RUVIA_MODEL(AlertCondition, RUVIA_REQUIRED_FIELD(type, ruvia::model_string), RUVIA_OPTIONAL_FIELD(elementKey, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("operator", comparison, ruvia::model_string), RUVIA_OPTIONAL_FIELD(changeDirection, ruvia::model_string), RUVIA_OPTIONAL_FIELD(value, ruvia::json_value), RUVIA_OPTIONAL_FIELD(changeRate, ruvia::json_value), RUVIA_OPTIONAL_FIELD(duration, ruvia::json_value), RUVIA_OPTIONAL_FIELD(bitIndex, ruvia::json_value));

namespace alertRequest {
inline bool decimalText(std::string_view raw, bool allowNegative) {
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

inline std::optional<std::string> scalarText(const ruvia::json_value& object, std::string_view field) {
    const auto value = object.get<ruvia::json_value>(field).take_value();
    if (!value || value->is_null()) {
        return std::nullopt;
    }
    if (value->is_string()) {
        const auto decoded = object.get<ruvia::model_string>(field).take_value();
        auto text = service::utils::trim(decoded->view());
        if (text.size() > 128) {
            service::common::fail(20001, "告警条件值过长", 400);
        }
        return text;
    }
    if (value->is_number() || value->is_boolean()) {
        return service::utils::trim(value->view());
    }
    service::common::fail(20001, "告警条件值必须是标量", 400);
}

inline std::optional<std::int64_t> integerValue(const ruvia::json_value& object, std::string_view field) {
    const auto text = scalarText(object, field);
    if (!text || text->empty()) {
        return std::nullopt;
    }
    const auto result = service::utils::parseInt64(*text);
    if (!result) {
        service::common::fail(20001, "告警条件值必须是整数", 400);
    }
    return result;
}

inline void validateConditions(std::string_view raw) {
    const auto parsed = ruvia::json_value::parse(raw);
    if (!parsed.has_value()) {
        service::common::fail(20001, "至少配置一个告警条件", 400);
    }
    std::size_t count = 0;
    const bool valid = parsed.value().for_each_element([&](const ruvia::json_value& value) {
        const auto condition = value.get<AlertCondition>();
        if (!condition) {
            service::common::fail(20001, "告警条件字段类型无效", 400);
        }

        ++count;
        const auto type = service::utils::trim(condition->get<"type">().view());
        if (type == "offline") {
            const auto duration = integerValue(value, "duration");
            if (duration && (*duration < 1 || *duration > 86400)) {
                service::common::fail(20001, "离线检测时长超出允许范围", 400);
            }
            return true;
        }
        const auto& element = condition->get<"elementKey">();
        if (!element || service::utils::trim(element->view()).empty() || service::utils::trim(element->view()).size() > 128) {
            service::common::fail(20001, "请选择告警要素", 400);
        }
        if (type == "threshold") {
            const auto& comparison = condition->get<"comparison">();
            const auto op = comparison ? service::utils::trim(comparison->view()) : "";
            if (op != ">" && op != ">=" && op != "<" && op != "<=" && op != "==" && op != "!=") {
                service::common::fail(20001, "告警比较符无效", 400);
            }
            const auto threshold = scalarText(value, "value");
            if (!threshold || threshold->empty()) {
                service::common::fail(20001, "告警阈值不能为空", 400);
            }
            if (op != "==" && op != "!=" && !decimalText(*threshold, true)) {
                service::common::fail(20001, "告警阈值必须是数字", 400);
            }
        } else if (type == "rate_of_change") {
            const auto& requested = condition->get<"changeDirection">();
            const auto direction = requested ? service::utils::trim(requested->view()) : "any";
            if (direction != "any" && direction != "rise" && direction != "fall") {
                service::common::fail(20001, "变化方向无效", 400);
            }
            const auto rate = scalarText(value, "changeRate");
            if (rate && !rate->empty() && !decimalText(*rate, false)) {
                service::common::fail(20001, "变化率必须是非负数字", 400);
            }
        } else {
            service::common::fail(20001, "告警条件类型无效", 400);
        }
        const auto bit = integerValue(value, "bitIndex");
        if (bit && (*bit < 0 || *bit > 62)) {
            service::common::fail(20001, "位索引超出允许范围", 400);
        }
        return true;
    });
    if (!valid || count == 0) {
        service::common::fail(20001, "至少配置一个告警条件", 400);
    }
}
} // namespace alertRequest

inline bool isAlertName(const ruvia::model_string& value) {
    const auto name = service::utils::trim(value.view());
    return !name.empty() && name.size() <= 128;
}

inline bool isAlertUuidList(const ruvia::model_array<ruvia::model_string>& values) {
    return !values.empty() && values.size() <= 1000 && std::ranges::all_of(values, [](const ruvia::model_string& id) {
        return ruvia::uuid::try_parse(id.view()).has_value();
    });
}

inline std::vector<std::string> uniqueAlertIds(const ruvia::model_array<ruvia::model_string>& values) {
    std::set<std::string> ids;
    for (const auto& value : values) {
        ids.emplace(value.view());
    }
    return { ids.begin(), ids.end() };
}

RUVIA_MODEL(ApplyTemplateInput, RUVIA_REQUIRED_FIELD_NAME("template_id", templateId, ruvia::model_string, RUVIA_UUID("请选择告警模板")), RUVIA_REQUIRED_FIELD_NAME("device_ids", deviceIds, ruvia::model_array<ruvia::model_string>, RUVIA_CUSTOM(isAlertUuidList, "请选择有效的目标设备")));
RUVIA_MODEL(ApplyTemplateResult, RUVIA_REQUIRED_FIELD(success, std::int64_t), RUVIA_REQUIRED_FIELD(total, std::int64_t), RUVIA_REQUIRED_FIELD(createdIds, ruvia::model_array<ruvia::model_string>));
RUVIA_MODEL(AlertBatchBody, RUVIA_REQUIRED_FIELD(ids, ruvia::model_array<ruvia::model_string>, RUVIA_CUSTOM(isAlertUuidList, "请选择有效的操作对象")));
// 条件和扩展协议列表保留原文；条件的跨字段业务约束在 Service 中校验。
RUVIA_MODEL(RuleInput, RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_CUSTOM(isAlertName, "规则名称无效")), RUVIA_REQUIRED_FIELD_NAME("device_id", deviceId, ruvia::model_string, RUVIA_UUID("请选择关联设备")), RUVIA_OPTIONAL_FIELD(severity, ruvia::model_string, decltype(kDefaultSeverity), RUVIA_ONE_OF("severity 无效", "critical", "warning", "info")), RUVIA_REQUIRED_FIELD(conditions, ruvia::json_value), RUVIA_OPTIONAL_FIELD(logic, ruvia::model_string, decltype(kDefaultLogic), RUVIA_ONE_OF("logic 无效", "and", "or")), RUVIA_OPTIONAL_FIELD_NAME("silence_duration", silenceDuration, std::int64_t, decltype(kDefaultSilenceDuration), RUVIA_MIN(0, "静默时长不能为负"), RUVIA_MAX(86400, "静默时长过长")), RUVIA_OPTIONAL_FIELD_NAME("recovery_condition", recoveryCondition, ruvia::model_string, decltype(kDefaultRecoveryCondition), RUVIA_MAX_BYTES(32, "恢复条件过长")), RUVIA_OPTIONAL_FIELD_NAME("recovery_wait_seconds", recoveryWaitSeconds, std::int64_t, decltype(kDefaultRecoveryWaitSeconds), RUVIA_MIN(0, "恢复等待不能为负"), RUVIA_MAX(86400, "恢复等待过长")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, decltype(kDefaultStatus), RUVIA_ONE_OF("status 无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD(remark, ruvia::model_string, decltype(kDefaultRemark), RUVIA_MAX_BYTES(500, "备注过长")));
RUVIA_MODEL(TemplateInput, RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_CUSTOM(isAlertName, "模板名称无效")), RUVIA_OPTIONAL_FIELD(category, ruvia::model_string, decltype(kDefaultCategory), RUVIA_MAX_BYTES(64, "分类过长")), RUVIA_OPTIONAL_FIELD(description, ruvia::model_string, decltype(kDefaultDescription), RUVIA_MAX_BYTES(500, "描述过长")), RUVIA_OPTIONAL_FIELD(severity, ruvia::model_string, decltype(kDefaultSeverity), RUVIA_ONE_OF("severity 无效", "critical", "warning", "info")), RUVIA_REQUIRED_FIELD(conditions, ruvia::json_value), RUVIA_OPTIONAL_FIELD(logic, ruvia::model_string, decltype(kDefaultLogic), RUVIA_ONE_OF("logic 无效", "and", "or")), RUVIA_OPTIONAL_FIELD_NAME("silence_duration", silenceDuration, std::int64_t, decltype(kDefaultSilenceDuration), RUVIA_MIN(0, "静默时长不能为负"), RUVIA_MAX(86400, "静默时长过长")), RUVIA_OPTIONAL_FIELD_NAME("recovery_condition", recoveryCondition, ruvia::model_string, decltype(kDefaultRecoveryCondition), RUVIA_MAX_BYTES(32, "恢复条件过长")), RUVIA_OPTIONAL_FIELD_NAME("recovery_wait_seconds", recoveryWaitSeconds, std::int64_t, decltype(kDefaultRecoveryWaitSeconds), RUVIA_MIN(0, "恢复等待不能为负"), RUVIA_MAX(86400, "恢复等待过长")), RUVIA_OPTIONAL_FIELD_NAME("applicable_protocols", applicableProtocols, ruvia::json_value), RUVIA_OPTIONAL_FIELD_NAME("protocol_config_id", protocolConfigId, ruvia::model_string, decltype(kDefaultProtocolConfigId), RUVIA_CUSTOM(service::common::isOptionalUuidField, "协议配置无效")));

RUVIA_MODEL(AlertIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("id 必须是 UUID")));
RUVIA_MODEL(AlertListQuery, RUVIA_OPTIONAL_FIELD(page, std::int64_t, decltype(kDefaultPage), RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD(pageSize, std::int64_t, decltype(kDefaultPageSize), RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(keyword, ruvia::model_string), RUVIA_OPTIONAL_FIELD(deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(ruleId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(severity, ruvia::model_string), RUVIA_OPTIONAL_FIELD(category, ruvia::model_string));

// One serialized record in the records page row shape.
struct AlertRecordRow {
    std::string id;
    std::string json;
};

// Serialized records page and the rows it shows (live records channel).
struct AlertRecordPage {
    std::string json;
    std::vector<AlertRecordRow> rows;
};

} // namespace service::alert
