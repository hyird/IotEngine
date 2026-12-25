#include <algorithm>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>

#include "service/modules/protocol/mqtt/report.internal.h"
#include "service/modules/protocol/validation/model.internal.h"
#include "service/utils/json.h"
#include "service/utils/payload.h"

namespace service::protocol::internal {

namespace {

void validateMqttTopicProperties(std::string_view topic, const ruvia::model_array<DeviceParameterDefinition>& properties, bool controlPoints = false) {
    for (const auto level : utils::splitPayload(topic, "/")) {
        if (level.starts_with("{param:") && level.ends_with('}')) {
            const auto name = level.substr(7, level.size() - 8);
            if (std::none_of(properties.begin(), properties.end(), [name](const auto& property) {
                    return property.template get<"name">().view() == name && property.template get<"dataType">().view() != "JSON";
                })) {
                throw std::invalid_argument("Topic 引用了未定义或非标量的固有属性: " + std::string(name));
            }
        } else if (level.find_first_of("{}") != std::string_view::npos && !(controlPoints && level.starts_with("{point:") && level.ends_with('}'))) {
            throw std::invalid_argument("Topic 只能引用当前消息可用的用户属性，且须独占一层");
        }
    }
}

void validateCommandResponse(const MqttCommandMessage& message, const ruvia::model_array<common::MqttPoint>& points, const ruvia::model_array<DeviceParameterDefinition>& definitions) {
    if (const auto& response = message.get<"response">(); response) {
        validateMqttTopicProperties(response->get<"topic">().view(), definitions);
        std::set<std::string> selectors;
        bool matchesId = false;
        utils::PayloadMessage payload(message.get<"templateText">().view());
        const utils::PayloadRecord source(payload.json());
        for (const auto& field : response->get<"matchFields">()) {
            (void)utils::jsonFieldSegments(field.view());
            if (field.view().empty() || field.view().size() > 256 || !selectors.emplace(field.view()).second) {
                throw std::invalid_argument("回执关联字段无效或重复");
            }
            const auto value = source.field(field.view());
            if (!value) {
                throw std::invalid_argument("回执关联字段须出现在指令模板中");
            }
            if (const auto* text = std::get_if<std::string>(&*value); text && text->starts_with("$point:")) {
                for (const auto& point : points) {
                    if (point.template get<"name">().view() == std::string_view(*text).substr(7)) {
                        matchesId = std::any_of(message.get<"requiredPointIds">().begin(), message.get<"requiredPointIds">().end(), [&](const auto& id) {
                                        return id.view() == point.template get<"id">().view();
                                    }) ||
                            matchesId;
                    }
                }
            }
        }
        if (!matchesId) {
            throw std::invalid_argument("回执关联字段须包含用户定义的必填控制属性路径");
        }
        (void)utils::jsonFieldSegments(response->get<"codeField">().view());
    }
}

void validateCommand(const MqttCommandMessage& message, const utils::JsonValueTemplate& parsed, const MqttConfig& config, const std::map<std::string, bool, std::less<>>& templatePoints, std::set<std::string, std::less<>>& writableIds) {
    const auto& points = *config.get<"points">();
    std::set<std::string, std::less<>> referenced, topicNames, requiredIds;
    for (const auto level : utils::splitPayload(message.get<"topic">().view(), "/")) {
        if (level.starts_with("{param:") && level.ends_with('}')) {
            continue;
        }
        if (level.starts_with("{point:") && level.ends_with('}')) {
            const auto pointName = level.substr(7, level.size() - 8);
            const auto point = templatePoints.find(pointName);
            if (point == templatePoints.end() || !point->second) {
                throw std::invalid_argument("控制 Topic 引用了未知或不可写属性");
            }
            topicNames.emplace(pointName);
        } else if (level.find_first_of("{}") != std::string_view::npos) {
            throw std::invalid_argument("控制 Topic 占位符须独占一层");
        }
    }
    for (const auto& point : points) {
        if (parsed.references("$point:" + std::string(point.get<"name">().view())) || topicNames.contains(point.get<"name">().view())) {
            referenced.emplace(point.get<"id">().view());
        }
    }
    if (referenced.empty()) {
        throw std::invalid_argument("控制消息至少需要引用一个属性");
    }
    validateCommandResponse(message, points, *config.get<"parameters">());
    utils::JsonValueTemplate::Values requiredValues;
    for (const auto& token : parsed.references()) {
        if (token.starts_with("$param:")) {
            requiredValues.emplace(token, "null");
        }
    }
    for (const auto& id : message.get<"requiredPointIds">()) {
        if (!referenced.contains(id.view()) || !requiredIds.emplace(id.view()).second) {
            throw std::invalid_argument("必填控制点必须属于当前消息且不能重复");
        }
        for (const auto& point : points) {
            if (point.get<"id">().view() == id.view()) {
                requiredValues.emplace("$point:" + std::string(point.get<"name">().view()), "null");
            }
        }
    }
    for (const auto& point : points) {
        if (topicNames.contains(point.get<"name">().view()) && !requiredIds.contains(point.get<"id">().view())) {
            throw std::invalid_argument("控制 Topic 中的属性必须设为必填");
        }
    }
    // 数组不能省略下标；对象字段可以省略，且不补造值。
    (void)parsed.render(requiredValues);
    writableIds.insert(referenced.begin(), referenced.end());
}

service::common::Result<void> validateTemplates(const MqttConfig& typed, std::string_view format, const std::map<std::string, bool, std::less<>>& templatePoints) {
    const auto& definitions = typed.get<"parameters">();
    const auto& topic = typed.get<"topic">();
    const auto& points = typed.get<"points">();
    const auto& commandTopic = typed.get<"commandTopic">();
    const auto& commands = typed.get<"commands">();
    validateMqttTopicProperties(topic->view(), *definitions);
    if (commandTopic) {
        validateMqttTopicProperties(commandTopic->view(), *definitions);
    }
    const auto validateTemplate = [&](std::string_view input, bool report = false) {
        service::utils::JsonValueTemplate::Tokens allowed, sparse;
        if (report) {
            allowed.insert("$time");
        }
        for (const auto& property : *definitions) {
            allowed.insert("$param:" + std::string(property.get<"name">().view()));
        }
        for (const auto& [name, writable] : templatePoints) {
            const auto token = "$point:" + name;
            allowed.insert(token);
            sparse.insert(token);
        }
        const service::utils::JsonValueTemplate parsed(input, allowed, sparse, report, 16384, 32);
        for (const auto& [name, writable] : templatePoints) {
            if (!parsed.references("$point:" + name)) {
                continue;
            }
            if (!report && !writable) {
                throw std::invalid_argument("指令模板引用不可写点位: " + name);
            }
        }
        return parsed;
    };
    if (commands) {
        if (format != "json") {
            throw std::invalid_argument("多条控制消息仅用于 JSON");
        }
        std::set<std::string, std::less<>> messageIds, messageNames, writableIds;
        for (const auto& message : *commands) {
            if (!messageIds.emplace(message.get<"id">().view()).second || !messageNames.emplace(message.get<"name">().view()).second) {
                return invalidConfig(kMqttCommandInvalid);
            }
            validateMqttTopicProperties(message.get<"topic">().view(), *definitions, true);
            const auto parsed = validateTemplate(message.get<"templateText">().view());
            validateCommand(message, parsed, typed, templatePoints, writableIds);
        }
        for (const auto& point : *points) {
            if (point.get<"writable">().value_or(false) != writableIds.contains(point.get<"id">().view())) {
                throw std::invalid_argument("属性可写状态与控制消息引用不一致");
            }
        }
    }
    if (const auto& value = typed.get<"commandTemplate">(); value && !value->view().empty()) {
        if (format != "json") {
            throw std::invalid_argument("指令模板仅用于 JSON");
        }
        validateTemplate(value->view());
    }
    if (const auto& value = typed.get<"reportTemplate">(); value) {
        if (format != "json") {
            throw std::invalid_argument("上报模板仅用于 JSON");
        }
        validateTemplate(value->view(), true);
    }
    return {};
}

} // namespace

service::common::Result<std::string> validateMqttMessage(const common::MqttReportPort& mqtt, const MqttConfig& typed) {
    try {
        const auto& definitions = typed.get<"parameters">();
        const auto identityProperty = typed.get<"identityProperty">().view();
        if (!definitions || std::none_of(definitions->begin(), definitions->end(), [&](const auto& property) {
                return property.template get<"name">().view() == identityProperty && property.template get<"dataType">().view() == "STRING";
            })) {
            return invalidConfig("请选择文本类型的固有属性作为设备标识符");
        }
        const auto& topic = typed.get<"topic">();
        if (!topic) {
            return invalidConfig("MQTT Topic 过滤器无效");
        }
        const auto& commandTopic = typed.get<"commandTopic">();
        const auto& commands = typed.get<"commands">();
        if (commands && ((commandTopic && !commandTopic->view().empty()) || (typed.get<"commandTemplate">() && !typed.get<"commandTemplate">()->view().empty()))) {
            return invalidConfig("控制消息最多 32 条，且不能与旧版单条控制配置同时使用");
        }
        const auto& codeField = typed.get<"deviceCodeField">();
        const auto& recordsPath = typed.get<"recordsPath">();
        const auto format = typed.get<"payloadFormat">() ? typed.get<"payloadFormat">()->view() : std::string_view("json");
        const auto identity = typed.get<"identitySource">() ? typed.get<"identitySource">()->view() : (codeField && !codeField->view().empty() ? std::string_view("payload") : std::string_view("bound"));
        if (identity == "payload" && (!codeField || codeField->view().empty())) {
            return invalidConfig("负载识别需要设备标识字段");
        }
        if (identity == "bound" && topic->view().find_first_of("+#") != std::string_view::npos) {
            return invalidConfig("通配 Topic 需要从 Topic 或负载识别设备");
        }
        const auto recordLength = typed.get<"recordLength">().value_or(0);
        const auto validateSelector = [&](std::string_view selector) {
            if (selector.size() > 256) {
                throw std::invalid_argument("字段路径过长");
            }
            if (format == "json") {
                (void)service::utils::jsonFieldSegments(selector);
            } else if (format == "text") {
                if (service::utils::payloadIndex(selector) > 4096) {
                    throw std::invalid_argument("文本列号超出范围");
                }
            } else {
                const service::utils::BinaryPayloadField field(selector);
                if (recordLength && field.offset + field.length > static_cast<std::size_t>(recordLength)) {
                    throw std::invalid_argument("二进制字段超出记录长度");
                }
            }
        };
        if (identity == "payload") {
            validateSelector(codeField->view());
        }
        if (recordsPath && !recordsPath->view().empty()) {
            if (format != "json") {
                throw std::invalid_argument("记录路径仅用于 JSON");
            }
            (void)service::utils::jsonFieldSegments(recordsPath->view());
        }
        if (const auto& timeField = typed.get<"timeField">(); timeField && !timeField->view().empty()) {
            validateSelector(timeField->view());
        }
        const auto& points = typed.get<"points">();
        if (!points) {
            return invalidConfig("MQTT 点位配置无效");
        }
        std::set<std::string_view> ids, fields;
        std::map<std::string, bool, std::less<>> templatePoints;
        for (const auto& point : *points) {
            const auto name = point.get<"name">().view(), field = point.get<"field">().view();
            if (!ids.emplace(point.get<"id">().view()).second ||
                (field.empty() && (format != "json" || !typed.get<"reportTemplate">())) ||
                (!field.empty() && (!fields.emplace(field).second || (codeField && codeField->view() == field)))) {
                return invalidConfig(common::kMqttPointInvalid);
            }
            if (!templatePoints.emplace(std::string(name), point.get<"writable">().value_or(false)).second) {
                return invalidConfig("MQTT 点位名称重复");
            }
            if (!field.empty()) {
                validateSelector(field);
            }
            if (const auto& enums = point.get<"enumValues">(); enums) {
                std::set<std::string> inputs, outputs;
                for (const auto& value : *enums) {
                    const auto input = value.get<"input">().view(), output = value.get<"output">().view();
                    const auto converted = service::utils::convertPayloadValue(service::utils::PayloadScalar{ std::string(output) }, point.get<"dataType">().view());
                    if (!inputs.emplace(input).second || !converted || !outputs.emplace(service::utils::payloadScalarJson(*converted)).second) {
                        return invalidConfig(common::kMqttEnumInvalid);
                    }
                }
            }
            if (point.get<"writable">().value_or(false) &&
                !commands && (!commandTopic || commandTopic->view().empty())) {
                return invalidConfig("可写 MQTT 点位需要指令 Topic");
            }
        }
        if (auto templatesValid = validateTemplates(typed, format, templatePoints); !templatesValid) {
            return service::common::err(std::move(templatesValid.error()));
        }
        const auto& text = typed.get<"reportTemplate">();
        return mqtt.timeField(typed.get<"timeSource">(), typed.get<"timeField">(), text ? &*text : nullptr);
    } catch (const std::invalid_argument& error) {
        return invalidConfig(error.what());
    }
}

} // namespace service::protocol::internal
