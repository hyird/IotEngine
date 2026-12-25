#include <functional>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "service/modules/protocol/mqtt/report.internal.h"
#include "service/modules/protocol/validation/model.internal.h"
#include "service/utils/mqtt.h"
#include "service/utils/payload.h"

namespace service::protocol::internal {

namespace {

// 多消息配置中，设备属性不含绑定字段；Topic、时间及字段路径均由消息提供。
RUVIA_MODEL(ReportPoint, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(dataType, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string), RUVIA_OPTIONAL_FIELD(writable, bool), RUVIA_OPTIONAL_FIELD(enumValues, ruvia::model_array<common::MqttValueMapping>));
RUVIA_MODEL(ReportDevice, RUVIA_REQUIRED_FIELD(identityProperty, ruvia::model_string), RUVIA_OPTIONAL_FIELD(parameters, ruvia::model_array<DeviceParameterDefinition>), RUVIA_OPTIONAL_FIELD(storagePolicy, ruvia::model_string), RUVIA_OPTIONAL_FIELD(qos, std::int64_t), RUVIA_OPTIONAL_FIELD(commandTopic, ruvia::model_string), RUVIA_OPTIONAL_FIELD(commandTemplate, ruvia::model_string), RUVIA_OPTIONAL_FIELD(commands, ruvia::model_array<MqttCommandMessage>), RUVIA_REQUIRED_FIELD(points, ruvia::model_array<ReportPoint>));

constexpr std::string_view kMqttFieldTypeInvalid = "MQTT 配置字段类型无效";

service::common::Result<void> validateSubscriptionQos(const MqttConfig& config) {
    const auto qos = config.get<"qos">().value_or(1);
    if (qos != 1 && qos != 2) {
        return invalidConfig(kMqttQosInvalid);
    }
    return {};
}

template <ruvia::fixed_string field>
void moveOptional(auto& target, auto& source) {
    if (auto value = std::move(source).template take<field>()) {
        target.template set<field>(std::move(*value));
    } else {
        target.template reset<field>();
    }
}

// 预览只知道示例设备标识，其余固有属性占位符匹配任意单层。
bool matchesMqttExample(const MqttConfig& config, const MqttPreviewBody& example) {
    const auto filter = config.get<"topic">()->view();
    const auto& code = example.get<"deviceCode">();
    const auto identity = config.get<"identityProperty">().view();
    std::string expanded;
    expanded.reserve(filter.size());
    bool first = true;
    for (const auto level : utils::splitPayload(filter, "/")) {
        if (!first) {
            expanded += '/';
        }
        first = false;
        if (level.starts_with("{param:") && level.ends_with('}')) {
            expanded += code && !code->view().empty() && level.substr(7, level.size() - 8) == identity ? code->view() : "+";
        } else {
            expanded += level;
        }
    }
    return utils::mqtt::topicMatches(expanded, example.get<"topic">().view());
}

} // namespace

service::common::Result<MqttConfig> mqttReportDevice(const ruvia::json_value& config) {
    auto parsed = parseLastValue<ReportDevice>(config, false);
    if (!parsed) {
        if (const auto message = validationMessage(parsed.error())) {
            return invalidConfig(*message);
        }
        for (const auto& issue : parsed.error().issues()) {
            const auto path = issue.field();
            if (path.starts_with("points[") && (path.ends_with(".id") || path.find('.') == std::string_view::npos)) {
                return invalidConfig("设备属性标识无效");
            }
        }
        return invalidConfig(kMqttFieldTypeInvalid);
    }
    auto& source = *parsed;
    MqttConfig typed;
    typed.set<"identityProperty">(std::move(source).take<"identityProperty">()).set<"payloadFormat">("json");
    moveOptional<"parameters">(typed, source);
    moveOptional<"storagePolicy">(typed, source);
    moveOptional<"qos">(typed, source);
    moveOptional<"commandTopic">(typed, source);
    moveOptional<"commandTemplate">(typed, source);
    moveOptional<"commands">(typed, source);
    auto& points = typed.ensure<"points">();
    points.reserve(source.get<"points">().size());
    for (auto& property : source.ensure<"points">()) {
        auto& point = points.emplace_back();
        point.set<"id">(std::move(property).take<"id">())
            .set<"name">(std::move(property).take<"name">())
            .set<"dataType">(std::move(property).take<"dataType">())
            .set<"field">("");
        moveOptional<"unit">(point, property);
        moveOptional<"writable">(point, property);
        moveOptional<"enumValues">(point, property);
    }
    return typed;
}

// 只保留预览命中的布局，其余消息也须逐条通过单消息模型和业务校验。
service::common::Result<std::optional<common::MqttReportLayout>> validateMqtt(const common::MqttReportPort& mqtt, const ruvia::json_value& config, const MqttPreviewBody* preview) {
    std::optional<common::MqttReportLayout> selected;
    const auto validate = [&](const MqttConfig& typed) -> service::common::Result<void> {
        if (auto qosValid = validateSubscriptionQos(typed); !qosValid) {
            return qosValid;
        }
        auto timeField = validateMqttMessage(mqtt, typed);
        if (!timeField) {
            return service::common::err(std::move(timeField.error()));
        }
        if (preview && !selected && matchesMqttExample(typed, *preview)) {
            selected.emplace(mqtt.layout({ .recordsPath = typed.get<"recordsPath">(), .deviceCodeField = typed.get<"deviceCodeField">(), .identitySource = typed.get<"identitySource">(), .timeFormat = typed.get<"timeFormat">(), .topicDeviceSegment = typed.get<"topicDeviceSegment">(), .payloadFormat = typed.get<"payloadFormat">(), .delimiter = typed.get<"delimiter">(), .recordDelimiter = typed.get<"recordDelimiter">(), .recordLength = typed.get<"recordLength">() }, *typed.get<"points">(), std::move(*timeField)));
        }
        return {};
    };
    try {
        auto reports = mqtt.reports(config);
        if (reports.empty()) {
            const auto parsed = parseConfig<MqttConfig>(config, {}, kMqttFieldTypeInvalid, false);
            if (!parsed) {
                return service::common::err(parsed.error());
            }
            if (auto valid = validate(*parsed); !valid) {
                return service::common::err(std::move(valid.error()));
            }
            return selected;
        }
        auto typedResult = mqttReportDevice(config);
        if (!typedResult) {
            return service::common::err(std::move(typedResult.error()));
        }
        auto typed = std::move(*typedResult);
        if (auto qosValid = validateSubscriptionQos(typed); !qosValid) {
            return service::common::err(std::move(qosValid.error()));
        }
        auto& points = typed.ensure<"points">();
        std::set<std::string, std::less<>> pointIds;
        for (const auto& point : points) {
            pointIds.emplace(point.get<"id">().view());
        }
        for (auto& report : reports) {
            const auto fields = mqtt.fields(report, pointIds);
            typed.set<"topic">(std::move(report).take<"topic">()).set<"reportTemplate">(std::move(report).take<"reportTemplate">());
            moveOptional<"qos">(typed, report);
            moveOptional<"recordsPath">(typed, report);
            moveOptional<"deviceCodeField">(typed, report);
            moveOptional<"identitySource">(typed, report);
            moveOptional<"topicDeviceSegment">(typed, report);
            moveOptional<"timeField">(typed, report);
            moveOptional<"timeSource">(typed, report);
            moveOptional<"timeFormat">(typed, report);
            for (auto& point : points) {
                const auto field = fields.find(point.get<"id">().view());
                point.set<"field">(field == fields.end() ? std::string_view{} : field->second);
            }
            ruvia::validator checks;
            ruvia::validate_model(typed, checks);
            if (!checks.ok()) {
                return invalidConfig(checks.issues().front().message());
            }
            if (auto valid = validate(typed); !valid) {
                return service::common::err(std::move(valid.error()));
            }
        }
    } catch (const std::invalid_argument& error) {
        return invalidConfig(error.what());
    }
    return selected;
}

} // namespace service::protocol::internal
