#include <functional>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include "service/modules/protocol/mqtt/report.internal.h"
#include "service/modules/protocol/validation/model.internal.h"
#include "service/utils/json.h"
#include "service/utils/mqtt.h"
#include "service/utils/payload.h"

namespace service::protocol::internal {

namespace {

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

// 管理层将多消息逐条映射到与单消息相同的字段约束。只保留预览命中的模型，仍须校验其余消息。
std::optional<common::MqttReportLayout> validateMqtt(const common::MqttReportPort& mqtt, const ruvia::json_value& config, const MqttPreviewBody* preview) {
    std::optional<common::MqttReportLayout> selected;
    const auto validate = [&](std::string_view message) {
        try {
            auto typed = configurationModel<MqttConfig>(message);
            auto timeField = validateMqttMessage(mqtt, typed);
            if (preview && !selected && matchesMqttExample(typed, *preview)) {
                selected.emplace(mqtt.layout({ .recordsPath = typed.get<"recordsPath">(), .deviceCodeField = typed.get<"deviceCodeField">(), .identitySource = typed.get<"identitySource">(), .timeFormat = typed.get<"timeFormat">(), .topicDeviceSegment = typed.get<"topicDeviceSegment">(), .payloadFormat = typed.get<"payloadFormat">(), .delimiter = typed.get<"delimiter">(), .recordDelimiter = typed.get<"recordDelimiter">(), .recordLength = typed.get<"recordLength">() }, *typed.get<"points">(), std::move(timeField)));
            }
        } catch (const std::invalid_argument&) {
            fail("MQTT 配置字段类型无效");
        }
    };
    try {
        const auto reports = mqtt.reports(config);
        if (reports.empty()) {
            validate(config.view());
            return selected;
        }
        std::string base = "{";
        (void)config.for_each_field([&](std::string_view name, const ruvia::json_value& value) {
            if (name == "identityProperty" || name == "parameters" || name == "storagePolicy" ||
                name == "commandTopic" || name == "commandTemplate" || name == "commands") {
                base += utils::jsonQuoted(name) + ':';
                base.append(value.view());
                base += ',';
            }
            return true;
        });
        std::set<std::string, std::less<>> pointIds;
        std::vector<std::pair<std::string_view, std::string>> points;
        const auto rawPoints = config.get<ruvia::json_value>("points").take_value();
        (void)rawPoints->for_each_element([&](const ruvia::json_value& point) {
            const auto id = point.get<ruvia::model_string>("id").take_value();
            if (!id) {
                throw std::invalid_argument("设备属性标识无效");
            }
            const auto entry = pointIds.emplace(id->view()).first;
            auto& prefix = points.emplace_back(*entry, "{").second;
            (void)point.for_each_field([&](std::string_view name, const ruvia::json_value& value) {
                if (name != "field") {
                    prefix += utils::jsonQuoted(name) + ':';
                    prefix.append(value.view());
                    prefix += ',';
                }
                return true;
            });
            prefix += "\"field\":";
            return true;
        });
        std::string wire;
        for (const auto& report : reports) {
            const auto fields = mqtt.fields(report, pointIds);
            wire = base;
            const ruvia::json_value header(report);
            (void)header.for_each_field([&](std::string_view name, const ruvia::json_value& value) {
                if (name != "id" && name != "name" && name != "pointFields") {
                    wire += utils::jsonQuoted(name) + ':';
                    wire.append(value.view());
                    wire += ',';
                }
                return true;
            });
            wire += "\"payloadFormat\":\"json\",\"points\":[";
            for (const auto& [id, prefix] : points) {
                if (wire.back() != '[') {
                    wire += ',';
                }
                wire += prefix;
                const auto field = fields.find(id);
                wire += field == fields.end() ? "\"\"" : utils::jsonQuoted(field->second);
                wire += '}';
            }
            wire += "]}";
            validate(wire);
        }
    } catch (const std::invalid_argument& error) {
        fail(error.what());
    }
    return selected;
}

} // namespace service::protocol::internal
