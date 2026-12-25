#pragma once

#include <cstdint>

#include <ruvia/model_json.h>
#include <ruvia/model_schema.h>

#include "service/common/types/uuid.h"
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
inline constexpr auto kDefaultProtocols = RUVIA_DEFAULT(ruvia::model_array<ruvia::model_string>{}){};
inline constexpr auto kDefaultPage = RUVIA_DEFAULT(1){};
inline constexpr auto kDefaultPageSize = RUVIA_DEFAULT(20){};

struct OfflineCondition;
struct ThresholdCondition;
struct RateOfChangeCondition;

bool isAlertElementKey(const ruvia::model_string& value);
void validateCondition(const OfflineCondition& condition, ruvia::model_issue_sink& issues);
void validateCondition(const ThresholdCondition& condition, ruvia::model_issue_sink& issues);
void validateCondition(const RateOfChangeCondition& condition, ruvia::model_issue_sink& issues);

inline constexpr auto kConditionValidator = RUVIA_MODEL_VALIDATE(validateCondition){};
using ElementKeyField = RUVIA_REQUIRED_FIELD(elementKey, ruvia::model_string, RUVIA_CUSTOM(isAlertElementKey, "请选择告警要素"));

// 仅多态标量保留原始 JSON 类型，避免把数值转为字符串或损失十进制精度。
RUVIA_MODEL(OfflineCondition, decltype(kConditionValidator), RUVIA_OPTIONAL_FIELD(duration, ruvia::json_value));
RUVIA_MODEL(ThresholdCondition, decltype(kConditionValidator), ElementKeyField, RUVIA_REQUIRED_FIELD_NAME("operator", comparison, ruvia::model_string, RUVIA_ONE_OF("告警比较符无效", ">", ">=", "<", "<=", "==", "!=")), RUVIA_REQUIRED_FIELD(value, ruvia::json_value), RUVIA_OPTIONAL_FIELD(bitIndex, ruvia::json_value));
RUVIA_MODEL(RateOfChangeCondition, decltype(kConditionValidator), ElementKeyField, RUVIA_OPTIONAL_FIELD(changeDirection, ruvia::model_string, RUVIA_ONE_OF("变化方向无效", "any", "rise", "fall")), RUVIA_OPTIONAL_FIELD(changeRate, ruvia::json_value), RUVIA_OPTIONAL_FIELD(bitIndex, ruvia::json_value));

using AlertCondition = ruvia::tagged_variant<"type", ruvia::tagged_case<"offline", OfflineCondition>, ruvia::tagged_case<"threshold", ThresholdCondition>, ruvia::tagged_case<"rate_of_change", RateOfChangeCondition>>;
using AlertConditions = ruvia::model_array<AlertCondition>;
using ConditionsField = RUVIA_REQUIRED_FIELD(conditions, AlertConditions, RUVIA_NOT_EMPTY("至少配置一个告警条件"));

inline bool isAlertName(const ruvia::model_string& value) {
    const auto name = service::utils::trim(value.view());
    return !name.empty() && name.size() <= 128;
}

RUVIA_MODEL(ApplyTemplateInput, RUVIA_REQUIRED_FIELD_NAME("template_id", templateId, ruvia::model_string, RUVIA_UUID("请选择告警模板")), RUVIA_REQUIRED_FIELD_NAME("device_ids", deviceIds, ruvia::model_array<ruvia::model_string>, RUVIA_NOT_EMPTY("请选择有效的目标设备"), RUVIA_MAX(1000, "请选择有效的目标设备"), RUVIA_EACH(RUVIA_UUID("请选择有效的目标设备"))));
RUVIA_MODEL(ApplyTemplateResult, RUVIA_REQUIRED_FIELD(success, std::int64_t), RUVIA_REQUIRED_FIELD(total, std::int64_t), RUVIA_REQUIRED_FIELD(createdIds, ruvia::model_array<ruvia::model_string>));
RUVIA_MODEL(AlertBatchBody, RUVIA_REQUIRED_FIELD(ids, ruvia::model_array<ruvia::model_string>, RUVIA_NOT_EMPTY("请选择有效的操作对象"), RUVIA_MAX(1000, "请选择有效的操作对象"), RUVIA_EACH(RUVIA_UUID("请选择有效的操作对象"))));
RUVIA_MODEL(RuleInput, RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_CUSTOM(isAlertName, "规则名称无效")), RUVIA_REQUIRED_FIELD_NAME("device_id", deviceId, ruvia::model_string, RUVIA_UUID("请选择关联设备")), RUVIA_OPTIONAL_FIELD(severity, ruvia::model_string, decltype(kDefaultSeverity), RUVIA_ONE_OF("severity 无效", "critical", "warning", "info")), ConditionsField, RUVIA_OPTIONAL_FIELD(logic, ruvia::model_string, decltype(kDefaultLogic), RUVIA_ONE_OF("logic 无效", "and", "or")), RUVIA_OPTIONAL_FIELD_NAME("silence_duration", silenceDuration, std::int64_t, decltype(kDefaultSilenceDuration), RUVIA_MIN(0, "静默时长不能为负"), RUVIA_MAX(86400, "静默时长过长")), RUVIA_OPTIONAL_FIELD_NAME("recovery_condition", recoveryCondition, ruvia::model_string, decltype(kDefaultRecoveryCondition), RUVIA_MAX_BYTES(32, "恢复条件过长")), RUVIA_OPTIONAL_FIELD_NAME("recovery_wait_seconds", recoveryWaitSeconds, std::int64_t, decltype(kDefaultRecoveryWaitSeconds), RUVIA_MIN(0, "恢复等待不能为负"), RUVIA_MAX(86400, "恢复等待过长")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, decltype(kDefaultStatus), RUVIA_ONE_OF("status 无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD(remark, ruvia::model_string, decltype(kDefaultRemark), RUVIA_MAX_BYTES(500, "备注过长")));
RUVIA_MODEL(TemplateInput, RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_CUSTOM(isAlertName, "模板名称无效")), RUVIA_OPTIONAL_FIELD(category, ruvia::model_string, decltype(kDefaultCategory), RUVIA_MAX_BYTES(64, "分类过长")), RUVIA_OPTIONAL_FIELD(description, ruvia::model_string, decltype(kDefaultDescription), RUVIA_MAX_BYTES(500, "描述过长")), RUVIA_OPTIONAL_FIELD(severity, ruvia::model_string, decltype(kDefaultSeverity), RUVIA_ONE_OF("severity 无效", "critical", "warning", "info")), ConditionsField, RUVIA_OPTIONAL_FIELD(logic, ruvia::model_string, decltype(kDefaultLogic), RUVIA_ONE_OF("logic 无效", "and", "or")), RUVIA_OPTIONAL_FIELD_NAME("silence_duration", silenceDuration, std::int64_t, decltype(kDefaultSilenceDuration), RUVIA_MIN(0, "静默时长不能为负"), RUVIA_MAX(86400, "静默时长过长")), RUVIA_OPTIONAL_FIELD_NAME("recovery_condition", recoveryCondition, ruvia::model_string, decltype(kDefaultRecoveryCondition), RUVIA_MAX_BYTES(32, "恢复条件过长")), RUVIA_OPTIONAL_FIELD_NAME("recovery_wait_seconds", recoveryWaitSeconds, std::int64_t, decltype(kDefaultRecoveryWaitSeconds), RUVIA_MIN(0, "恢复等待不能为负"), RUVIA_MAX(86400, "恢复等待过长")), RUVIA_OPTIONAL_FIELD_NAME("applicable_protocols", applicableProtocols, ruvia::model_array<ruvia::model_string>, decltype(kDefaultProtocols)), RUVIA_OPTIONAL_FIELD_NAME("protocol_config_id", protocolConfigId, ruvia::model_string, decltype(kDefaultProtocolConfigId), RUVIA_CUSTOM(service::common::isOptionalUuidField, "协议配置无效")));

RUVIA_MODEL(AlertIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("id 必须是 UUID")));
RUVIA_MODEL(AlertListQuery, RUVIA_OPTIONAL_FIELD(page, std::int64_t, decltype(kDefaultPage), RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD(pageSize, std::int64_t, decltype(kDefaultPageSize), RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(keyword, ruvia::model_string), RUVIA_OPTIONAL_FIELD(deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(ruleId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(severity, ruvia::model_string), RUVIA_OPTIONAL_FIELD(category, ruvia::model_string));

enum class AlertRecordStatus : std::uint8_t {
    Active,
    Acknowledged,
    Resolved,
};

enum class AlertRecordAction : std::uint8_t {
    Acknowledge,
    Resolve,
};

[[nodiscard]] constexpr std::string_view alertRecordStatusText(AlertRecordStatus status) noexcept {
    switch (status) {
        case AlertRecordStatus::Active:
            return "active";
        case AlertRecordStatus::Acknowledged:
            return "acknowledged";
        case AlertRecordStatus::Resolved:
            return "resolved";
    }
    return "resolved";
}

[[nodiscard]] constexpr std::optional<AlertRecordStatus> parseAlertRecordStatus(std::string_view text) noexcept {
    if (text == "active") {
        return AlertRecordStatus::Active;
    }
    if (text == "acknowledged") {
        return AlertRecordStatus::Acknowledged;
    }
    if (text == "resolved") {
        return AlertRecordStatus::Resolved;
    }
    return std::nullopt;
}

// 显式纯领域告警记录状态机：active -> acknowledged / resolved，acknowledged -> resolved。
struct AlertRecordStateMachine final {
    [[nodiscard]] static constexpr std::optional<AlertRecordStatus> transition(AlertRecordStatus current, AlertRecordAction action) noexcept {
        switch (action) {
            case AlertRecordAction::Acknowledge:
                return current == AlertRecordStatus::Active ? std::optional(AlertRecordStatus::Acknowledged) : std::nullopt;
            case AlertRecordAction::Resolve:
                return (current == AlertRecordStatus::Active || current == AlertRecordStatus::Acknowledged)
                    ? std::optional(AlertRecordStatus::Resolved)
                    : std::nullopt;
        }
        return std::nullopt;
    }
};

} // namespace service::alert
