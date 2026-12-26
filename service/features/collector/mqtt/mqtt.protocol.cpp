#include "service/features/collector/mqtt/mqtt.protocol.h"

#include <algorithm>
#include <concepts>
#include <optional>
#include <stdexcept>
#include <utility>

#include "service/utils/base64.h"

namespace service::collector::mqtt {

namespace {

using common::MqttReport;
using common::MqttReportLayout;
using common::MqttReportRecord;

ruvia::json_value payloadScalarValue(const utils::PayloadScalar& value) {
    return std::visit([](const auto& item) {
        return ruvia::json_value::from(item);
    },
                      value);
}

RUVIA_MODEL(SavedPublish, RUVIA_REQUIRED_FIELD(header, unsigned), RUVIA_REQUIRED_FIELD(body, ruvia::model_string), RUVIA_REQUIRED_FIELD(messageId, ruvia::model_string), RUVIA_REQUIRED_FIELD(time, std::int64_t));

// 先按 reports 分流，points 留给对应的 Config / ReportDevice 强类型模型读取，
// 避免单消息和多消息采用不同的点位约束时重复解码或误用旧字段。
RUVIA_MODEL(ReportSelection, RUVIA_OPTIONAL_FIELD(reports, ruvia::model_array<MqttReport>));

// 多消息配置的根只描述设备和控制能力，忽略遗留的根 Topic、载荷设置及点位 field。
RUVIA_MODEL(ReportPoint, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(dataType, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string), RUVIA_OPTIONAL_FIELD(writable, bool), RUVIA_OPTIONAL_FIELD(enumValues, ruvia::model_array<ValueMapping>));
RUVIA_MODEL(ReportDevice, RUVIA_REQUIRED_FIELD(identityProperty, ruvia::model_string), RUVIA_OPTIONAL_FIELD(commandTopic, ruvia::model_string), RUVIA_OPTIONAL_FIELD(commandTemplate, ruvia::model_string), RUVIA_OPTIONAL_FIELD(commands, ruvia::model_array<CommandMessage>), RUVIA_REQUIRED_FIELD(points, ruvia::model_array<ReportPoint>));

std::string mqttDeviceIdentifier(std::string_view name, const ruvia::json_value& properties) {
    auto value = properties.get<std::string>(name).take_value();
    if (name.empty() || !value || value->empty()) {
        throw std::invalid_argument("设备标识固有属性不能为空: " + std::string(name));
    }
    return std::move(*value);
}

std::string mqttPropertyTopic(std::string_view topic, const ruvia::json_value& properties, bool controlPoints = false) {
    std::string result;
    bool first = true;
    for (const auto level : utils::splitPayload(topic, "/")) {
        if (!first) {
            result += '/';
        }
        first = false;
        if (level.starts_with("{param:") && level.ends_with('}')) {
            const auto name = level.substr(7, level.size() - 8);
            const auto value = properties.get<ruvia::json_value>(name).take_value();
            std::optional<utils::PayloadScalar> scalar;
            if (value) {
                if (value->is_string()) {
                    scalar = value->get<std::string>();
                } else if (const auto number = value->get<double>()) {
                    scalar = *number;
                } else if (const auto flag = value->get<bool>()) {
                    scalar = *flag;
                }
            }
            if (!scalar) {
                throw std::invalid_argument("Topic 固有属性缺失或不是标量: " + std::string(name));
            }
            const auto text = utils::payloadScalarText(std::move(*scalar));
            if (text.empty() || text.find_first_of("/+#\0", 0, 4) != std::string::npos) {
                throw std::invalid_argument("Topic 固有属性值无效: " + std::string(name));
            }
            result += text;
        } else {
            if (level.find_first_of("{}") != std::string_view::npos && !(controlPoints && level.starts_with("{point:") && level.ends_with('}'))) {
                throw std::invalid_argument("Topic 只能引用用户定义的属性，且须独占一层");
            }
            result += level;
        }
    }
    if (result.size() > 1024) {
        throw std::invalid_argument("Topic 超过 1024 字节");
    }
    return result;
}

std::string deviceTopic(std::string_view input, const ruvia::json_value& properties, bool filter = false, bool controlPoints = false) {
    auto topic = mqttPropertyTopic(input, properties, controlPoints);
    if (topic.empty() || !validText(topic) || (!filter && topic.find_first_of("+#") != std::string::npos)) {
        throw std::invalid_argument("MQTT topic must be a concrete UTF-8 topic");
    }
    if (filter) {
        const auto levels = service::utils::splitPayload(topic, "/");
        for (std::size_t i = 0; i < levels.size(); ++i) {
            if ((levels[i].find('+') != std::string_view::npos && levels[i] != "+") ||
                (levels[i].find('#') != std::string_view::npos && (levels[i] != "#" || i + 1 != levels.size()))) {
                throw std::invalid_argument("invalid MQTT topic filter");
            }
        }
    }
    return topic;
}

// 缺少 reports 表示旧版单条消息。存在时，每条消息必须有唯一的标识、名称和可区分的 Topic。
ruvia::model_array<MqttReport> decodeMqttReports(const auto& config) {
    std::optional<ReportSelection> selection = config.template get<ReportSelection>();
    if (!selection) {
        throw std::invalid_argument("MQTT 上报消息须为 1–32 条，并定义设备属性");
    }
    auto decoded = std::move(*selection).take<"reports">();
    if (!decoded) {
        return {};
    }
    if (decoded->empty() || decoded->size() > 32) {
        throw std::invalid_argument("MQTT 上报消息须为 1–32 条，并定义设备属性");
    }
    std::set<std::string_view> reportIds, names;
    std::vector<std::vector<std::string_view>> filters;
    filters.reserve(decoded->size());
    for (const auto& report : *decoded) {
        auto levels = utils::splitPayload(report.get<"topic">().view(), "/");
        for (auto& level : levels) {
            if (level.starts_with("{param:")) {
                level = "+";
            }
        }
        for (const auto& previous : filters) {
            if (utils::mqtt::filtersOverlap(previous, levels)) {
                throw std::invalid_argument("同一设备的上报 Topic 不能重复或交叉匹配");
            }
        }
        if (!ruvia::uuid::try_parse(report.get<"id">().view()) || !reportIds.emplace(report.get<"id">().view()).second ||
            report.get<"name">().view().empty() || report.get<"name">().view().size() > 100 ||
            !names.emplace(report.get<"name">().view()).second) {
            throw std::invalid_argument("上报消息标识、名称和 Topic 必须有效且唯一");
        }
        filters.push_back(std::move(levels));
    }
    return std::move(*decoded);
}

// 一个消息的绑定与设备属性按 pointId 关联；视图仅在该消息存活期间有效。
std::map<std::string_view, std::string_view> mqttReportFields(const MqttReport& report, const std::set<std::string, std::less<>>& pointIds) {
    std::map<std::string_view, std::string_view> fields;
    for (const auto& field : report.get<"pointFields">()) {
        const auto id = field.get<"pointId">().view();
        const auto selector = field.get<"field">().view();
        if (!pointIds.contains(id) || selector.empty() || !fields.emplace(id, selector).second) {
            throw std::invalid_argument("上报消息引用了未知或重复属性");
        }
    }
    if (fields.empty()) {
        throw std::invalid_argument("每条上报消息至少绑定一个属性");
    }
    return fields;
}

// 裸键和指向同一键的 JSON Pointer 必须比较为同一个关联字段。
std::string canonicalSelector(std::string_view selector) {
    if (selector.empty() || selector.starts_with('/')) {
        utils::parseJsonFieldPath(selector, nullptr);
        return std::string(selector);
    }
    return utils::jsonPointerKey(selector);
}

void findMqttTimeField(const ruvia::json_value_view& value, const std::string& path, std::string& result, unsigned depth = 0) {
    if (depth > 32) {
        throw std::invalid_argument("JSON 不能超过 32 层");
    }
    if (value.get<std::string>() == "$time") {
        if (!result.empty()) {
            throw std::invalid_argument("$time 只能出现一次");
        }
        result = path;
    } else if (value.is_object()) {
        (void)value.for_each_field([&](std::string_view key, const ruvia::json_value_view& child) {
            findMqttTimeField(child, path + utils::jsonPointerKey(key), result, depth + 1);
            return true;
        });
    } else if (value.is_array()) {
        std::size_t index = 0;
        (void)value.for_each_element([&](const ruvia::json_value_view& child) {
            findMqttTimeField(child, path + '/' + std::to_string(index++), result, depth + 1);
            return true;
        });
    }
}

// 从模板解析时间位置，保留未声明 timeSource 的旧 API 选择器契约。
std::string mqttReportTimeField(const std::optional<ruvia::model_string>& source, const std::optional<ruvia::model_string>& configured, const ruvia::model_string* text) {
    const auto mode = source ? source->view() : std::string_view{};
    const auto field = configured ? configured->view() : std::string_view{};
    std::string marker;
    if (text) {
        const auto parsed = ruvia::json_value_view::parse(text->view());
        if (!parsed.has_value()) {
            throw std::invalid_argument("上报模板 JSON 无效");
        }
        findMqttTimeField(parsed.value(), "", marker);
    }
    if (source && mode != "payload" && mode != "received") {
        throw std::invalid_argument("数据时间无效");
    }
    if (mode == "received" && (!marker.empty() || !field.empty())) {
        throw std::invalid_argument("数据时间选择“以上报时间为准”时，不能配置 $time 或时间字段路径");
    }
    if (mode == "payload" && marker.empty()) {
        throw std::invalid_argument("数据时间选择 $time 时，上报模板必须包含一个完整的 \"$time\"");
    }
    if (!marker.empty() && !field.empty() && utils::jsonFieldSegments(marker) != utils::jsonFieldSegments(field)) {
        throw std::invalid_argument("$time 所在位置与保存的时间字段不一致");
    }
    return marker.empty() ? std::string(field) : marker;
}

// 旧配置从点位自身读取字段，多消息配置只使用当前消息的绑定，均按设备属性顺序解码。
struct BoundReportOptions : common::MqttReportOptions {
    const std::map<std::string_view, std::string_view>& fields;
};

template <typename Options, typename PointModel>
MqttReportLayout mqttReportLayout(const Options& config, const ruvia::model_array<PointModel>& points, std::string timeField) {
    const auto option = [](const auto& value, std::string_view fallback) {
        return value ? std::string(value->view()) : std::string(fallback);
    };
    MqttReportLayout layout;
    layout.format = option(config.payloadFormat, "json");
    layout.delimiter = option(config.delimiter, ",");
    layout.recordDelimiter = option(config.recordDelimiter, "\n");
    layout.recordLength = static_cast<std::size_t>(config.recordLength.value_or(0));
    layout.recordsPath = option(config.recordsPath, "");
    layout.deviceCodeField = option(config.deviceCodeField, "");
    layout.identitySource = option(config.identitySource, layout.deviceCodeField.empty() ? "bound" : "payload");
    layout.timeField = layout.format == "json" ? canonicalSelector(timeField) : std::move(timeField);
    layout.timeFormat = option(config.timeFormat, "unix_ms");
    layout.topicDeviceSegment = static_cast<std::size_t>(config.topicDeviceSegment.value_or(1));
    if constexpr (std::same_as<PointModel, ReportPoint>) {
        layout.points.reserve(config.fields.size());
    } else {
        layout.points.reserve(points.size());
    }
    for (const auto& point : points) {
        const auto id = point.template get<"id">().view();
        std::string_view field;
        if constexpr (std::same_as<PointModel, ReportPoint>) {
            const auto match = config.fields.find(id);
            if (match == config.fields.end()) {
                continue;
            }
            field = match->second;
        } else {
            field = point.template get<"field">().view();
            if (field.empty()) {
                continue;
            }
        }
        auto& mapped = layout.points.emplace_back();
        mapped.id = id;
        mapped.name = point.template get<"name">().view();
        mapped.field = layout.format == "json" ? canonicalSelector(field) : std::string(field);
        mapped.dataType = point.template get<"dataType">().view();
        mapped.unit = option(point.template get<"unit">(), "");
        if (const auto& mappings = point.template get<"enumValues">(); mappings) {
            mapped.enums.reserve(mappings->size());
            for (const auto& mapping : *mappings) {
                mapped.enums.emplace_back(mapping.template get<"input">().view(), mapping.template get<"output">().view());
            }
        }
    }
    return layout;
}

// identitySource=topic 时 Topic 指定层即设备编码；层不存在时为空。
std::string_view mqttReportTopicDeviceCode(const MqttReportLayout& layout, std::string_view topic) {
    const auto levels = utils::splitPayload(topic, "/");
    return layout.topicDeviceSegment < levels.size() ? levels[layout.topicDeviceSegment] : std::string_view{};
}

// 按上报配置解码一条消息：拆分记录、提取设备编码、解析设备时间、映射枚举并转换类型。
// boundDeviceCode 为 identitySource=bound 时的设备编码；记录无设备时间时使用 receivedAtMs，
// 设备时间无效时 timeValid=false。载荷或字段选择器无效时抛出 std::invalid_argument。
std::vector<MqttReportRecord> decodeMqttReport(const MqttReportLayout& layout, std::string_view topic, utils::PayloadMessage& payload, std::string_view boundDeviceCode, std::string_view timezone, std::int64_t receivedAtMs, std::vector<bool>* covered) {
    std::vector<MqttReportRecord> result;
    const auto defaultCode = layout.identitySource == "topic" ? mqttReportTopicDeviceCode(layout, topic) : boundDeviceCode;
    std::size_t ordinal = 0;
    payload.visitRecords(layout.format, layout.recordsPath, layout.recordDelimiter, layout.recordLength, layout.delimiter, [&](const utils::PayloadRecord& record) {
        ++ordinal;
        if (covered && covered->size() < ordinal) {
            covered->push_back(false);
        }
        std::string deviceCode;
        if (layout.identitySource == "payload") {
            if (auto code = record.field(layout.deviceCodeField)) {
                deviceCode = utils::payloadScalarText(std::move(*code));
            }
            // 共享 Topic 先按记录归属筛选。其他设备的时间、枚举和点位无需转换。
            if (covered && deviceCode != boundDeviceCode) {
                return;
            }
        } else {
            deviceCode = defaultCode;
        }
        auto& decoded = result.emplace_back();
        decoded.deviceCode = std::move(deviceCode);
        decoded.occurredAtMs = receivedAtMs;
        if (!layout.timeField.empty()) {
            if (const auto time = record.field(layout.timeField)) {
                const auto timestamp = utils::payloadTimestamp(*time, layout.timeFormat, timezone);
                decoded.timeValid = timestamp.has_value();
                if (timestamp) {
                    decoded.occurredAtMs = *timestamp;
                }
            }
        }
        decoded.values.reserve(layout.points.size());
        for (const auto& point : layout.points) {
            auto value = record.field(point.field);
            if (value && !point.enums.empty()) {
                const auto key = utils::payloadScalarText(std::move(*value));
                const auto found = std::find_if(point.enums.begin(), point.enums.end(), [&](const auto& mapping) {
                    return mapping.first == key;
                });
                value = found == point.enums.end() ? std::nullopt : std::optional(utils::PayloadScalar{ found->second });
            }
            decoded.values.push_back(value ? utils::convertPayloadValue(std::move(*value), point.dataType) : std::nullopt);
        }
        if (covered && decoded.timeValid && decoded.deviceCode == boundDeviceCode && std::ranges::any_of(decoded.values, [](const auto& value) {
                return value.has_value();
            })) {
            (*covered)[ordinal - 1] = true;
        }
    });
    return result;
}

std::vector<MqttReportRecord> decodeMqttPreview(const MqttReportLayout& layout, std::string_view topic, std::string_view input, std::string_view boundDeviceCode, std::string_view timezone, std::int64_t receivedAtMs) {
    utils::PayloadMessage payload(input);
    return decodeMqttReport(layout, topic, payload, boundDeviceCode, timezone, receivedAtMs, nullptr);
}

} // namespace

common::MqttReportPort reportPort() {
    return { .deviceIdentifier = mqttDeviceIdentifier, .propertyTopic = mqttPropertyTopic, .reports = decodeMqttReports, .fields = mqttReportFields, .timeField = mqttReportTimeField, .layout = mqttReportLayout<common::MqttReportOptions, common::MqttPoint>, .decode = decodeMqttPreview };
}

TargetRules::TargetRules(const LinkTargetDefinition& target, std::span<const DeviceDefinition* const> devices) {
    auto connection = ruvia::parse_json<Connection>(target.mqttConfig);
    if (!connection.has_value()) {
        throw std::invalid_argument("invalid MQTT connection configuration");
    }
    connection_ = std::move(connection).value();
    const auto clientId = connection_.get<"clientId">().view();
    keepAlive_ = connection_.get<"keepAliveSeconds">().value_or(60);
    if (clientId.empty() || !validText(clientId) || keepAlive_ < 1 || keepAlive_ > 65535) {
        throw std::invalid_argument("invalid MQTT client ID or keep alive");
    }
    const auto& username = connection_.get<"username">();
    const auto& password = connection_.get<"password">();
    if (username && !validText(username->view())) {
        throw std::invalid_argument("invalid MQTT username");
    }
    if (password && !password->view().empty() && (!username || username->view().empty())) {
        throw std::invalid_argument("MQTT password requires a username");
    }
    if (password && password->view().size() > 65535) {
        throw std::invalid_argument("MQTT password too long");
    }
    brokerIdentity_ = utils::sha256Hex(utils::mqtt::brokerHostKey(target.ip) + '\0' + std::to_string(target.port) + '\0' + std::string(clientId));
    subscriptions_.reserve(devices.size());
    for (const auto* device : devices) {
        const auto parsedConfiguration = ruvia::json_value_view::parse(device->calculationConfig);
        if (!parsedConfiguration.has_value()) {
            throw std::invalid_argument("invalid MQTT configuration");
        }
        const auto& configuration = parsedConfiguration.value();

        const auto reports = decodeMqttReports(configuration);
        const auto legacy = reports.empty() ? configuration.get<Config>() : std::nullopt;
        const auto multi = reports.empty() ? std::nullopt : configuration.get<ReportDevice>();
        if (!legacy && !multi) {
            throw std::invalid_argument("invalid MQTT report configuration");
        }
        auto& subscription = subscriptions_.emplace_back();
        const auto parsedParameters = ruvia::json_value::parse(device->parameters);
        if (!parsedParameters.has_value()) {
            throw std::invalid_argument("固有属性必须是 JSON 对象");
        }
        const auto& parameters = parsedParameters.value();
        if (!parameters.is_object()) {
            throw std::invalid_argument("固有属性必须是 JSON 对象");
        }
        (void)parameters.for_each_field([&](std::string_view name, const ruvia::json_value& value) {
            subscription.parameters.emplace("$param:" + std::string(name), value.get<ruvia::json_value>().value());
            return true;
        });
        const auto& controlTopic = legacy ? legacy->get<"commandTopic">() : multi->get<"commandTopic">();
        if (controlTopic && !controlTopic->view().empty()) {
            subscription.commandTopic = deviceTopic(controlTopic->view(), parameters);
        }
        std::map<std::string, bool, std::less<>> templatePoints;
        const auto collectPoints = [&](const auto& points) {
            subscription.points.reserve(points.size());
            for (const auto& point : points) {
                const auto name = point.template get<"name">().view();
                if (!templatePoints.emplace(name, point.template get<"writable">().value_or(false)).second) {
                    throw std::invalid_argument("MQTT 点位名称重复");
                }
                auto& mapping = subscription.points.emplace_back();
                mapping.id = point.template get<"id">().view();
                mapping.name = name;
                if (const auto& values = point.template get<"enumValues">(); values) {
                    for (const auto& value : *values) {
                        mapping.enums.emplace_back(value.template get<"input">().view(), value.template get<"output">().view());
                    }
                }
            }
        };
        if (legacy) {
            collectPoints(legacy->get<"points">());
        } else {
            collectPoints(multi->get<"points">());
        }
        const auto compileTemplate = [&](std::string_view input, bool report = false, const std::set<std::string, std::less<>>& required = {}) {
            service::utils::JsonValueTemplate::Tokens allowed, sparse;
            if (report) {
                allowed.insert("$time");
            }
            for (const auto& [token, value] : subscription.parameters) {
                allowed.insert(token);
            }
            for (const auto& [name, writable] : templatePoints) {
                const auto token = "$point:" + name;
                allowed.insert(token);
                if (!required.contains(token)) {
                    sparse.insert(token);
                }
            }
            service::utils::JsonValueTemplate result(input, allowed, sparse, report, 16384, 32, { "$param:" });
            for (const auto& [name, writable] : templatePoints) {
                if (!result.references("$point:" + name)) {
                    continue;
                }
                if (!report && !writable) {
                    throw std::invalid_argument("指令模板引用不可写点位: " + name);
                }
            }
            return result;
        };
        const auto& identity = legacy ? legacy->get<"identityProperty">() : multi->get<"identityProperty">();
        const auto identifier = mqttDeviceIdentifier(identity.view(), parameters);
        const auto addReport = [&](const auto& source, service::common::MqttReportLayout layout) {
            const auto qos = source.template get<"qos">().value_or(1);
            const auto& filter = source.template optional<"topic">();
            if (!filter || qos < 0 || qos > 2) {
                throw std::invalid_argument("invalid MQTT report Topic or QoS");
            }
            if (layout.format == "json") {
                layout.recordsPath = canonicalSelector(layout.recordsPath);
                layout.deviceCodeField = canonicalSelector(layout.deviceCodeField);
            }
            Report report{ .topic = deviceTopic(filter->view(), parameters, true), .identifier = identifier, .qos = static_cast<std::uint8_t>(qos == 0 ? 1 : qos), .layout = std::move(layout) };
            if (const auto& value = source.template optional<"reportTemplate">(); value) {
                if (report.layout.format != "json") {
                    throw std::invalid_argument("上报模板仅用于 JSON");
                }
                (void)compileTemplate(value->view(), true);
            }
            topics_[report.topic] = std::max(topics_[report.topic], report.qos);
            subscription.reports.push_back(std::move(report));
        };
        if (legacy) {
            const auto& text = legacy->get<"reportTemplate">();
            auto timeField = mqttReportTimeField(legacy->get<"timeSource">(), legacy->get<"timeField">(), text ? &*text : nullptr);
            addReport(*legacy, mqttReportLayout(common::MqttReportOptions{ .recordsPath = legacy->get<"recordsPath">(), .deviceCodeField = legacy->get<"deviceCodeField">(), .identitySource = legacy->get<"identitySource">(), .timeFormat = legacy->get<"timeFormat">(), .topicDeviceSegment = legacy->get<"topicDeviceSegment">(), .payloadFormat = legacy->get<"payloadFormat">(), .delimiter = legacy->get<"delimiter">(), .recordDelimiter = legacy->get<"recordDelimiter">(), .recordLength = legacy->get<"recordLength">() }, legacy->get<"points">(), std::move(timeField)));
        } else {
            std::set<std::string, std::less<>> pointIds;
            for (const auto& point : subscription.points) {
                pointIds.emplace(point.id);
            }
            subscription.reports.reserve(reports.size());
            for (const auto& report : reports) {
                const auto fields = mqttReportFields(report, pointIds);
                auto timeField = mqttReportTimeField(report.get<"timeSource">(), report.get<"timeField">(), &report.get<"reportTemplate">());
                addReport(report, mqttReportLayout(BoundReportOptions{ { .recordsPath = report.get<"recordsPath">(), .deviceCodeField = report.get<"deviceCodeField">(), .identitySource = report.get<"identitySource">(), .timeFormat = report.get<"timeFormat">(), .topicDeviceSegment = report.get<"topicDeviceSegment">(), .payloadFormat = {}, .delimiter = {}, .recordDelimiter = {}, .recordLength = {} }, fields }, multi->get<"points">(), std::move(timeField)));
            }
        }
        const auto& format = subscription.reports.front().layout.format;
        const auto& commandTemplate = legacy ? legacy->get<"commandTemplate">() : multi->get<"commandTemplate">();
        if (commandTemplate && !commandTemplate->view().empty()) {
            if (format != "json") {
                throw std::invalid_argument("指令模板仅用于 JSON");
            }
            subscription.commandTemplate = compileTemplate(commandTemplate->view());
        }
        const auto& commands = legacy ? legacy->get<"commands">() : multi->get<"commands">();
        if (commands) {
            if (format != "json" || commands->size() > 32 || !subscription.commandTopic.empty() || subscription.commandTemplate) {
                throw std::invalid_argument("MQTT 控制消息配置冲突或格式无效");
            }
            for (const auto& message : *commands) {
                std::set<std::string, std::less<>> required, topicTokens;
                for (const auto& id : message.get<"requiredPointIds">()) {
                    const auto point = std::find_if(subscription.points.begin(), subscription.points.end(), [&](const auto& point) {
                        return point.id == id.view();
                    });
                    if (point == subscription.points.end() || !required.emplace("$point:" + point->name).second) {
                        throw std::invalid_argument("必填控制点未知或重复");
                    }
                }
                const auto topic = deviceTopic(message.get<"topic">().view(), parameters, false, true);
                for (const auto level : service::utils::splitPayload(topic, "/")) {
                    if (level.starts_with("{param:") && level.ends_with('}')) {
                        continue;
                    }
                    if (level.starts_with("{point:") && level.ends_with('}')) {
                        const auto token = "$point:" + std::string(level.substr(7, level.size() - 8));
                        if (!required.contains(token)) {
                            throw std::invalid_argument("Topic 属性必须设为必填");
                        }
                        topicTokens.emplace(token);
                    } else if (level.find_first_of("{}") != std::string_view::npos) {
                        throw std::invalid_argument("Topic 占位符须独占一层");
                    }
                }
                auto compiled = compileTemplate(message.get<"templateText">().view(), false, required);
                service::utils::JsonValueTemplate::Values requiredValues;
                for (const auto& token : compiled.references()) {
                    if (token.starts_with("$param:")) {
                        requiredValues.try_emplace(token);
                    }
                }
                for (const auto& token : required) {
                    if (!compiled.references(token) && !topicTokens.contains(token)) {
                        throw std::invalid_argument("必填控制点不属于当前消息");
                    }
                    requiredValues.try_emplace(token);
                }
                (void)compiled.render(requiredValues);
                std::optional<Response> response;
                if (const auto& configured = message.get<"response">(); configured) {
                    response = Response{};
                    response->topic = deviceTopic(configured->get<"topic">().view(), parameters);
                    response->codeField = canonicalSelector(configured->get<"codeField">().view());
                    response->successCode = configured->get<"successCode">();
                    response->timeoutMs = configured->get<"timeoutMs">().value_or(10000);
                    for (const auto& field : configured->get<"matchFields">()) {
                        response->matchFields.push_back(canonicalSelector(field.view()));
                    }
                    if (response->matchFields.empty()) {
                        throw std::invalid_argument("回执关联字段不能为空");
                    }
                    topics_.try_emplace(response->topic, 1);
                }
                if (!subscription.commands.emplace(std::string(message.get<"id">().view()), CompiledCommand{ topic, std::move(compiled), std::move(topicTokens), std::move(response) }).second) {
                    throw std::invalid_argument("控制消息标识重复");
                }
            }
        }
    }

    // 建好全部规则后再借用其字符串，按目标内实际订阅和记录路径检查归属。
    using Fields = std::pair<std::string_view, std::string_view>;
    std::map<Fields, std::set<Fields>> identities;
    for (const auto& subscription : subscriptions_) {
        for (const auto& report : subscription.reports) {
            const auto& layout = report.layout;
            auto [group, inserted] = identities.try_emplace(Fields{ report.topic, layout.recordsPath });
            const bool bound = layout.identitySource == "bound";
            // 已登记但没有字段标识的记录组由首台设备独占。
            if (!inserted && (bound || group->second.empty())) {
                throw std::invalid_argument("shared MQTT topic cannot use bound identity");
            }
            if (!bound && !group->second.emplace(layout.deviceCodeField, report.identifier).second) {
                throw std::invalid_argument("duplicate device identifier on shared MQTT topic");
            }
        }
    }
    std::size_t subscribeBytes = 2;
    for (const auto& [topic, qos] : topics_) {
        subscribeBytes += 3 + topic.size();
        if (subscribeBytes > kMaxPacket) {
            throw std::invalid_argument("MQTT SUBSCRIBE exceeds packet limit");
        }
    }
}

void compileTargets(RuntimeSnapshot& snapshot) {
    std::vector<const DeviceDefinition*> devices;
    for (const auto& link : snapshot.links) {
        if (link.protocol != kMqttProtocol.name || link.status != "enabled") {
            continue;
        }
        for (const auto& target : link.targets) {
            if (target.status != "enabled") {
                continue;
            }
            devices.clear();
            snapshot.visitDevices(link.id, target.id, [&](const DeviceDefinition& device) {
                if (device.protocol == kMqttProtocol.name) {
                    devices.push_back(&device);
                }
            });
            snapshot.mqttTargets[link.id].emplace(target.id, std::make_shared<const TargetRules>(target, devices));
        }
    }
}

Session::Session(const LinkDefinition& link, std::string connectionId, std::string_view targetId, std::shared_ptr<const RuntimeSnapshot> snapshot, std::vector<const DeviceDefinition*> devices)
    : linkId_(link.id), connectionId_(std::move(connectionId)), binding_(link.id + ":" + std::string(targetId)), snapshot_(std::move(snapshot)), devices_(std::move(devices)) {
    if (const auto found = snapshot_->mqttTargets.find(link.id); found != snapshot_->mqttTargets.end()) {
        const auto rules = found->second.find(targetId);
        if (rules != found->second.end()) {
            rules_ = rules->second;
            return;
        }
    }
    // 直接创建协议会话的调用方也可传入未建索引的快照。
    const auto target = std::ranges::find(link.targets, targetId, &LinkTargetDefinition::id);
    if (target == link.targets.end()) {
        throw std::invalid_argument("MQTT broker configuration is missing");
    }
    rules_ = std::make_shared<const TargetRules>(*target, devices_);
}

bool Session::restore(SessionFields fields) {
    if (!fields.empty()) {
        const auto binding = fields.find("binding");
        if (binding == fields.end()) {
            throw std::invalid_argument("missing MQTT session binding");
        }
        retiring_ = binding->second != binding_ || fields.contains("retire");
        restored_ = std::move(fields);
    }
    return retiring_;
}

void Session::resume(bool present, std::vector<ProtocolAction>& actions) {
    if (present && restored_.empty()) {
        // 不接收无归属的旧队列。下次连接先清理 Broker，再以持久会话建连。
        changes_.reset = true;
        changes_.fields["binding"] = binding_;
        changes_.fields["retire"] = "1";
        throw std::invalid_argument("MQTT broker session has no local journal");
    }
    changes_.reset = !present;
    changes_.fields["binding"] = binding_;
    std::size_t pendingBytes = 0;
    if (present) {
        for (const auto& [field, value] : restored_) {
            if (field == "binding") {
                continue;
            }
            if (field.starts_with("t:")) {
                const auto topic = std::string_view(field).substr(2);
                if (topic.empty() || !validText(topic) || value.size() != 1 || value[0] < '0' || value[0] > '2') {
                    throw std::invalid_argument("invalid saved MQTT subscription");
                }
                previousTopics_.emplace(topic, static_cast<std::uint8_t>(value[0] - '0'));
                continue;
            }
            if (field.size() < 2) {
                throw std::invalid_argument("invalid MQTT session field");
            }
            const auto id = ruvia::parse_integer<std::uint16_t>(std::string_view(field).substr(1));
            if (!id || !*id) {
                throw std::invalid_argument("invalid saved MQTT packet identifier");
            }
            if (field.front() == 'd') {
                auto saved = ruvia::parse_json<SavedDelivery>(value);
                if (!saved || saved->get<"digest">().view().size() != 64 || saved->get<"seed">().view().empty()) {
                    throw std::invalid_argument("invalid saved MQTT delivery");
                }
                deliveries_.emplace(*id, std::move(*saved));
            } else if (field.front() == 'r') {
                auto saved = ruvia::parse_json<SavedPublish>(value);
                if (!saved || (saved->get<"header">() & ~9U) != 0x34 || saved->get<"messageId">().view().empty() || inbound_.size() >= kMaxInflight) {
                    throw std::invalid_argument("invalid saved MQTT PUBLISH");
                }
                const auto body = utils::decode_base64(saved->get<"body">().view(), kMaxPacket);
                const auto header = static_cast<std::uint8_t>(saved->get<"header">());
                const auto frame = packet(header, body);
                std::uint16_t restoredId = 0;
                auto message = decodePublish(header, { frame.data() + frame.size() - body.size(), body.size() }, frame, { .messageId = saved->get<"messageId">().view(), .receivedAtMs = saved->get<"time">() }, restoredId);
                pendingBytes += frame.size();
                if (restoredId != *id || pendingBytes > 16 * kMaxPacket) {
                    throw std::invalid_argument("invalid saved MQTT inflight packet");
                }
                inbound_.emplace(*id, std::move(message));
            } else if (field.front() == 's' && value == "1" && recoveringCommands_.size() < kMaxInflight) {
                recoveringCommands_.insert(*id);
                actions.push_back(send(acknowledgement(0x62, *id)));
            } else {
                throw std::invalid_argument("invalid saved MQTT session");
            }
        }
    }
    restored_.clear();
    if (!recoveringCommands_.empty()) {
        // 本轮 PUBREL 共用一个截止；重复 PUBREC 不得延长等待。
        actions.push_back(timer(kRecovery, kHandshakeTimeoutMs));
    }

    // Persist the union before sending. Zero means the request may have reached
    // the broker but its acknowledgement has not been committed locally yet.
    std::string removed;
    for (const auto& [topic, qos] : previousTopics_) {
        if (!rules_->topics_.contains(topic)) {
            if (!unsubscribeId_) {
                unsubscribeId_ = nextId();
                word(removed, unsubscribeId_);
            }
            text(removed, topic);
            if (qos != 0) {
                changes_.fields["t:" + topic] = "0";
            }
        }
    }
    if (unsubscribeId_) {
        actions.push_back(send(packet(0xa2, removed)));
    }
    std::string added;
    for (const auto& [topic, qos] : rules_->topics_) {
        const auto previous = previousTopics_.find(topic);
        if (previous != previousTopics_.end() && previous->second == qos) {
            continue;
        }
        if (!subscribeId_) {
            subscribeId_ = nextId();
            word(added, subscribeId_);
        }
        subscribing_.emplace(topic, qos);
        text(added, topic);
        added.push_back(static_cast<char>(qos));
        if (previous == previousTopics_.end() || previous->second != 0) {
            changes_.fields["t:" + topic] = "0";
        }
    }
    if (subscribeId_) {
        actions.push_back(send(packet(0x82, added)));
    }
    subscriptionsReady(actions);
}

void Session::subscriptionsReady(std::vector<ProtocolAction>& actions) {
    if (subscribeId_ || unsubscribeId_) {
        return;
    }
    for (const auto& [topic, qos] : previousTopics_) {
        if (!rules_->topics_.contains(topic)) {
            changes_.fields["t:" + topic] = {};
        }
    }
    for (const auto& [topic, qos] : subscribing_) {
        changes_.fields["t:" + topic] = std::to_string(qos);
    }
    previousTopics_.clear();
    subscribing_.clear();
    ready_ = true;
    actions.push_back(cancel(kHandshake));
}

void Session::completeInbound(std::uint16_t id) {
    if (inbound_.at(id).qos == 2) {
        changes_.fields["r" + std::to_string(id)] = {};
    } else {
        auto& delivery = deliveries_.at(id);
        delivery.set<"complete">(true);
        changes_.fields["d" + std::to_string(id)] = ruvia::to_json(delivery);
    }
    inbound_.erase(id);
}

Session::Inbound Session::decodePublish(std::uint8_t header, std::span<const std::uint8_t> body, const Bytes& frame, const ProtocolInput& input, std::uint16_t& id) {
    const auto qos = static_cast<std::uint8_t>((header >> 1) & 3);
    if (qos == 3 || (qos == 0 && (header & 8)) || body.size() < 2) {
        throw std::invalid_argument("invalid MQTT PUBLISH");
    }
    const auto length = static_cast<std::size_t>((body[0] << 8) | body[1]);
    if (!length || body.size() < 2 + length + (qos ? 2 : 0)) {
        throw std::invalid_argument("truncated MQTT topic");
    }
    std::string topic(reinterpret_cast<const char*>(body.data() + 2), length);
    if (!validText(topic) || topic.find_first_of("+#") != std::string::npos) {
        throw std::invalid_argument("invalid MQTT publish topic");
    }
    const auto offset = 2 + length;
    id = qos ? readId(body.subspan(offset)) : 0;
    const auto payload = body.subspan(offset + (qos ? 2 : 0));
    return { .qos = qos, .frame = std::make_shared<const Bytes>(frame), .topic = std::move(topic), .payload = std::string(reinterpret_cast<const char*>(payload.data()), payload.size()), .messageId = std::string(input.messageId), .time = input.receivedAtMs };
}

auto Session::connected() -> std::vector<ProtocolAction> {
    std::string body;
    text(body, "MQTT");
    body.push_back(4);
    const auto& username = rules_->connection_.get<"username">();
    const auto& password = rules_->connection_.get<"password">();
    const bool user = username && !username->view().empty(), pass = password && !password->view().empty();
    body.push_back(static_cast<char>((retiring_ ? 2 : 0) | (user ? 128 : 0) | (pass ? 64 : 0)));
    word(body, static_cast<std::uint16_t>(rules_->keepAlive_));
    text(body, rules_->connection_.get<"clientId">().view());
    if (user) {
        text(body, username->view());
    }
    if (pass) {
        word(body, static_cast<std::uint16_t>(password->view().size()));
        body.append(password->view());
    }
    return { send(packet(0x10, body)), timer(kHandshake, kHandshakeTimeoutMs) };
}

auto Session::consume(const ProtocolInput& input) -> std::vector<ProtocolAction> {
    if (closed_) {
        return {};
    }
    publishedAcks_.clear();
    std::vector<ProtocolAction> actions;
    try {
        constexpr std::size_t kMaximumReceiveBuffer = 2 * kMaxPacket + 10;
        if (buffer_.size() > kMaximumReceiveBuffer ||
            input.bytes.size() > kMaximumReceiveBuffer - buffer_.size()) {
            throw std::invalid_argument("MQTT receive buffer overflow");
        }
        buffer_.insert(buffer_.end(), input.bytes.begin(), input.bytes.end());
        std::size_t cursor = 0;
        while (!closed_ && buffer_.size() - cursor >= 2) {
            std::size_t length = 0, offset = 1, multiplier = 1;
            bool complete = false;
            for (unsigned i = 0; i < 4; ++i) {
                if (cursor + offset == buffer_.size()) {
                    break;
                }
                const auto digit = buffer_[cursor + offset++];
                length += (digit & 127) * multiplier;
                if (!(digit & 128)) {
                    if (i && digit == 0) {
                        throw std::invalid_argument("noncanonical MQTT length");
                    }
                    complete = true;
                    break;
                }
                if (i == 3) {
                    throw std::invalid_argument("invalid MQTT remaining length");
                }
                multiplier *= 128;
            }
            if (!complete) {
                break;
            }
            if (length > kMaxPacket) {
                throw std::invalid_argument("MQTT frame too large");
            }
            if (buffer_.size() - cursor < offset + length) {
                break;
            }
            Bytes frame(buffer_.begin() + static_cast<std::ptrdiff_t>(cursor), buffer_.begin() + static_cast<std::ptrdiff_t>(cursor + offset + length));
            cursor += offset + length;
            receive(frame[0], std::span(frame).subspan(offset), frame, input, actions);
        }
        if (cursor > 0) {
            buffer_.erase(buffer_.begin(), buffer_.begin() + static_cast<std::ptrdiff_t>(cursor));
        }
    } catch (const std::exception& error) {
        auto failure = disconnected(error.what());
        actions.insert(actions.end(), failure.begin(), failure.end());
        actions.push_back({ .kind = ProtocolActionKind::Close, .connectionId = connectionId_, .reason = "mqtt_protocol_error: " + std::string(error.what()) });
    }
    return actions;
}

auto Session::parsedPublished(std::uint64_t token) -> std::vector<ProtocolAction> {
    std::vector<ProtocolAction> actions;
    if (const auto completed = publishedAcks_.find(token); completed != publishedAcks_.end()) {
        for (const auto& ack : completed->second) {
            actions.push_back(send(ack));
        }
        return actions;
    }
    auto publication = publications_.extract(token);
    if (publication && --publication.mapped()->remaining == 0) {
        completeBatches(actions, token);
    }
    return actions;
}

void Session::completeBatches(std::vector<ProtocolAction>& actions, std::uint64_t token) {
    while (!batches_.empty() && !batches_.front().remaining) {
        auto& batch = batches_.front();
        if (batch.result) {
            auto& result = *batch.result;
            auto& command = outbound_.at(result.id);
            actions.push_back({ .kind = result.success ? ProtocolActionKind::CompleteCommand : ProtocolActionKind::FailCommand, .connectionId = connectionId_, .deviceId = command.deviceId, .commandId = command.commandId, .reason = std::move(result.reason) });
            if (command.brokerAcknowledged) {
                if (command.reply == ReplyState::Waiting) {
                    actions.push_back(cancel(kCommandBase + result.id));
                }
                outbound_.erase(result.id);
            } else {
                // 设备可能先于 Broker 确认。只给未完结的发送握手重新计时。
                if (command.reply == ReplyState::Committing) {
                    actions.push_back(timer(kCommandBase + result.id, command.response->timeoutMs));
                }
                command.reply = ReplyState::Completed;
            }
        }
        if (batch.id) {
            const auto qos = inbound_.at(batch.id).qos;
            completeInbound(batch.id);
            auto ack = acknowledgement(qos == 1 ? 0x40 : 0x70, batch.id);
            if (token) {
                publishedAcks_[token].push_back(ack);
            }
            actions.push_back(send(std::move(ack)));
        }
        batches_.pop_front();
    }
}

auto Session::execute(ProtocolCommand request) -> std::vector<ProtocolAction> {
    const auto fail = [&](std::string reason) {
        return std::vector<ProtocolAction>{ { .kind = ProtocolActionKind::FailCommand,
                                              .connectionId = connectionId_,
                                              .deviceId = request.deviceId,
                                              .commandId = request.id,
                                              .reason = std::move(reason) } };
    };
    if (!ready_ || closed_) {
        return fail("mqtt_not_ready");
    }
    const auto device = std::ranges::find(devices_, request.deviceId, &DeviceDefinition::id);
    if (device == devices_.end()) {
        return fail("mqtt_command_topic_missing");
    }
    const auto* subscription = &rules_->subscriptions_[device - devices_.begin()];
    if (subscription->commandTopic.empty() && subscription->commands.empty()) {
        return fail("mqtt_command_topic_missing");
    }
    if (outbound_.size() + recoveringCommands_.size() >= kMaxInflight) {
        return fail("mqtt_inflight_limit");
    }
    try {
        const auto elements = command::resolve(**device, request.elements, request.mqttMessageId);
        const TargetRules::CompiledCommand* selected = nullptr;
        if (!request.mqttMessageId.empty()) {
            const auto found = subscription->commands.find(request.mqttMessageId);
            if (found == subscription->commands.end()) {
                throw std::invalid_argument("command_invalid: 控制消息不存在");
            }
            selected = &found->second;
        }
        const auto* commandTemplate = selected ? &selected->payload : (subscription->commandTemplate ? &*subscription->commandTemplate : nullptr);
        PayloadObject payloadObject;
        service::utils::JsonValueTemplate::Values namedValues;
        if (commandTemplate) {
            for (const auto& token : commandTemplate->references()) {
                if (const auto param = subscription->parameters.find(token); param != subscription->parameters.end()) {
                    namedValues.emplace(token, param->second.get<ruvia::json_value>().value());
                }
            }
        }
        std::map<std::string, std::string, std::less<>> topicValues;
        const bool fieldPayload = !commandTemplate;
        // 与旧单消息控制编码一致，使用第一条上报消息的载荷约定和 QoS。
        const auto& primary = subscription->reports.front();
        const auto& layout = primary.layout;
        std::map<std::size_t, std::string> columns;
        std::string payload;
        std::vector<bool> occupied;
        const auto assign = [&](std::string_view field, const service::utils::PayloadScalar& value) {
            if (layout.format == "json") {
                payloadObject.assign(field, value);
            } else if (layout.format == "text") {
                const auto text = service::utils::payloadScalarText(value);
                if (text.find(layout.delimiter) != std::string::npos || text.find(layout.recordDelimiter) != std::string::npos) {
                    throw std::invalid_argument("指令文本包含分隔符");
                }
                if (!columns.emplace(service::utils::payloadIndex(field), text).second) {
                    throw std::invalid_argument("指令文本列重复");
                }
            } else {
                service::utils::writeBinaryPayloadField(payload, occupied, field, value);
            }
        };
        for (const auto& element : elements.elements) {
            const auto& point = *element.definition;
            const auto mapping = std::find_if(subscription->points.begin(), subscription->points.end(), [&](const auto& item) {
                return item.id == point.id;
            });
            if (mapping == subscription->points.end()) {
                throw std::invalid_argument("指令点位映射不存在");
            }
            auto value = service::utils::convertPayloadValue(service::utils::PayloadScalar{ element.value }, point.dataType);
            if (!value) {
                throw std::invalid_argument("指令值无效");
            }
            if (!mapping->enums.empty()) {
                bool found = false;
                for (const auto& [input, output] : mapping->enums) {
                    const auto converted = service::utils::convertPayloadValue(service::utils::PayloadScalar{ output }, point.dataType);
                    if (converted && *converted == *value) {
                        value = service::utils::PayloadScalar{ input };
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    throw std::invalid_argument("指令值没有对应的枚举原值");
                }
            }
            const auto token = "$point:" + mapping->name;
            if (commandTemplate && !commandTemplate->references(token) && !(selected && selected->topicTokens.contains(token))) {
                throw std::invalid_argument("请求点位未出现在指令模板中: " + mapping->name);
            }
            if (commandTemplate && commandTemplate->references(token)) {
                namedValues.emplace(token, payloadScalarValue(*value));
            }
            if (selected && selected->topicTokens.contains(token)) {
                auto textValue = service::utils::payloadScalarText(*value);
                if (textValue.empty() || !validText(textValue) || textValue.find_first_of("/+#") != std::string::npos) {
                    throw std::invalid_argument("command_invalid: Topic 属性值必须是非空且不含 /、+、# 的单层值");
                }
                topicValues.emplace(token, std::move(textValue));
            }
            if (fieldPayload) {
                assign(point.mqttField, *value);
            }
        }
        if (fieldPayload && layout.identitySource == "payload") {
            assign(layout.deviceCodeField, service::utils::PayloadScalar{ primary.identifier });
        }
        if (layout.format == "json") {
            if (commandTemplate) {
                payload = commandTemplate->render(namedValues);
            } else {
                payload = std::move(payloadObject).json(true).to_json_string();
            }
        } else if (layout.format == "text" && !columns.empty()) {
            if (columns.rbegin()->first > 4096) {
                throw std::invalid_argument("指令文本列超出范围");
            }
            for (std::size_t i = 0; i <= columns.rbegin()->first; ++i) {
                if (i) {
                    payload += layout.delimiter;
                }
                if (columns.contains(i)) {
                    payload += columns.at(i);
                }
            }
        } else if (layout.format == "binary" && layout.recordLength) {
            if (payload.size() > layout.recordLength) {
                throw std::invalid_argument("指令字段超出记录长度");
            }
            payload.resize(layout.recordLength, '\0');
        }
        std::string topic = subscription->commandTopic;
        if (selected) {
            bool first = true;
            for (const auto level : service::utils::splitPayload(selected->topic, "/")) {
                if (!first) {
                    topic += '/';
                }
                first = false;
                if (level.starts_with("{point:") && level.ends_with('}')) {
                    topic += topicValues.at("$point:" + std::string(level.substr(7, level.size() - 8)));
                } else {
                    topic += level;
                }
            }
            if (topic.size() > 1024) {
                throw std::invalid_argument("command_invalid: 控制 Topic 超过 1024 字节");
            }
        }
        const auto qos = primary.qos;
        Outbound pending{ request.id, request.deviceId, qos, false };
        if (selected && selected->response) {
            pending.response = &*selected->response;
            pending.matches.reserve(pending.response->matchFields.size());
            utils::PayloadMessage message(payload);
            const utils::PayloadRecord sent(message.json());
            for (const auto& field : pending.response->matchFields) {
                auto value = sent.field(field);
                if (!value) {
                    throw std::invalid_argument("command_invalid: 回执关联字段不在指令中");
                }
                pending.matches.emplace_back(field, std::move(*value));
            }
            // 收件范围是整个会话的具体 Topic。只有共同路径上的值不同，才能排除同一回执同时匹配。
            for (const auto& [packetId, previous] : outbound_) {
                if (previous.reply != ReplyState::Completed && previous.response && previous.response->topic == pending.response->topic) {
                    const bool distinct = std::any_of(pending.matches.begin(), pending.matches.end(), [&](const auto& match) {
                        return std::any_of(previous.matches.begin(), previous.matches.end(), [&](const auto& old) {
                            return old.first == match.first && old.second != match.second;
                        });
                    });
                    if (!distinct) {
                        throw std::invalid_argument("command_invalid: 回执关联值与在途指令不能区分");
                    }
                }
            }
        }
        const auto id = nextId();
        std::string body;
        text(body, topic);
        word(body, id);
        body.append(payload);
        auto publication = send(packet(0x30 | (qos << 1), body));
        const auto timeout = pending.response ? pending.response->timeoutMs : std::max<std::int64_t>(1, request.timeout.count());
        outbound_.emplace(id, std::move(pending));
        if (qos == 2) {
            // 断线时只补完已有交换，不重新发送控制载荷。
            changes_.fields["s" + std::to_string(id)] = "1";
        }
        publication.commandId = request.id;
        publication.deviceId = request.deviceId;
        auto deadline = timer(kCommandBase + id, timeout);
        deadline.commandId = request.id;
        return { std::move(publication), std::move(deadline) };
    } catch (const std::invalid_argument& error) {
        return fail(error.what());
    } catch (const std::out_of_range& error) {
        return fail(error.what());
    }
}

auto Session::cancelSend(std::string_view commandId) -> std::vector<ProtocolAction> {
    const auto found = std::ranges::find_if(outbound_, [&](const auto& item) {
        return item.second.commandId == commandId;
    });
    if (found == outbound_.end()) {
        return {};
    }
    const auto id = found->first;
    if (found->second.qos == 2) {
        // 已写入的发送检查点必须撤回，否则重连时会补发不存在的 PUBREL。
        changes_.fields["s" + std::to_string(id)] = {};
    }
    outbound_.erase(found);
    return { cancel(kCommandBase + id) };
}

auto Session::deadline(std::uint64_t token) -> std::vector<ProtocolAction> {
    if (closed_) {
        return {};
    }
    if (token == kKeepAlive) {
        return { send({ 0xc0, 0 }), timer(kPing, std::min<std::int64_t>(10000, rules_->keepAlive_ * 1000)) };
    }
    if (token >= kCommandBase) {
        const auto found = outbound_.find(static_cast<std::uint16_t>(token - kCommandBase));
        if (found != outbound_.end() && found->second.reply == ReplyState::Committing) {
            return {};
        }
        if (found != outbound_.end() && found->second.response && found->second.brokerAcknowledged) {
            auto action = ProtocolAction{ .kind = ProtocolActionKind::FailCommand, .connectionId = connectionId_, .deviceId = found->second.deviceId, .commandId = found->second.commandId, .reason = "mqtt_device_response_timeout" };
            outbound_.erase(found);
            return { std::move(action) };
        }
    }
    if (token == kHandshake || token == kPing || (token == kRecovery && !recoveringCommands_.empty()) ||
        (token >= kCommandBase && outbound_.contains(static_cast<std::uint16_t>(token - kCommandBase)))) {
        auto actions = disconnected("mqtt_response_timeout");
        actions.push_back({ .kind = ProtocolActionKind::Close, .connectionId = connectionId_, .reason = "mqtt_response_timeout" });
        return actions;
    }
    return {};
}

auto Session::disconnected(std::string_view reason) -> std::vector<ProtocolAction> {
    closed_ = true;
    ready_ = false;
    buffer_.clear();
    inbound_.clear();
    publications_.clear();
    batches_.clear();
    publishedAcks_.clear();
    std::vector<ProtocolAction> actions{ cancel(kHandshake), cancel(kKeepAlive), cancel(kPing) };
    if (!recoveringCommands_.empty()) {
        actions.push_back(cancel(kRecovery));
        recoveringCommands_.clear();
    }
    for (const auto& [id, request] : outbound_) {
        actions.push_back(cancel(kCommandBase + id));
        if (request.reply != ReplyState::Completed) {
            actions.push_back({ .kind = ProtocolActionKind::FailCommand, .connectionId = connectionId_, .deviceId = request.deviceId, .commandId = request.commandId, .reason = std::string(reason) });
        }
    }
    outbound_.clear();
    return actions;
}

auto Session::nextId() -> std::uint16_t {
    do {
        if (++packetId_ == 0) {
            ++packetId_;
        }
    } while (outbound_.contains(packetId_) || recoveringCommands_.contains(packetId_) || subscribeId_ == packetId_ || unsubscribeId_ == packetId_);
    return packetId_;
}

auto Session::readId(std::span<const std::uint8_t> bytes) -> std::uint16_t {
    if (bytes.size() < 2 || (!bytes[0] && !bytes[1])) {
        throw std::invalid_argument("invalid MQTT packet identifier");
    }
    return static_cast<std::uint16_t>((bytes[0] << 8) | bytes[1]);
}

auto Session::receive(std::uint8_t header, std::span<const std::uint8_t> body, const Bytes& frame, const ProtocolInput& input, std::vector<ProtocolAction>& actions) -> void {
    const auto type = header >> 4;
    if (type != 3 && header != 0x20 && header != 0x40 && header != 0x50 && header != 0x62 &&
        header != 0x70 && header != 0x90 && header != 0xb0 && header != 0xd0) {
        throw std::invalid_argument("unexpected MQTT control packet");
    }
    if (!connack_ && type != 2) {
        throw std::invalid_argument("MQTT expected CONNACK");
    }
    if (type == 2) {
        if (connack_ || body.size() != 2 || body[0] > 1 || body[1] != 0 || (retiring_ && body[0])) {
            throw std::invalid_argument("MQTT broker rejected CONNECT");
        }
        connack_ = true;
        if (retiring_) {
            changes_.reset = true;
            closed_ = true;
            actions.push_back({ .kind = ProtocolActionKind::Close, .connectionId = connectionId_, .reason = "mqtt_session_retired" });
            return;
        }
        resume(body[0] != 0, actions);
        actions.push_back(timer(kKeepAlive, rules_->keepAlive_ * 500));
        return;
    }
    if (type == 11) {
        if (!unsubscribeId_ || body.size() != 2 || readId(body) != unsubscribeId_) {
            throw std::invalid_argument("invalid MQTT UNSUBACK");
        }
        unsubscribeId_ = 0;
        subscriptionsReady(actions);
        return;
    }
    if (type == 9) {
        if (!subscribeId_ || readId(body) != subscribeId_ || body.size() != subscribing_.size() + 2) {
            throw std::invalid_argument("invalid MQTT SUBACK");
        }
        std::size_t i = 2;
        for (const auto& [topic, qos] : subscribing_) {
            const auto granted = body[i++];
            if (granted == 0 || granted > qos) {
                throw std::invalid_argument("MQTT subscription rejected");
            }
        }
        subscribeId_ = 0;
        subscriptionsReady(actions);
        return;
    }
    if (type == 13) {
        if (!body.empty()) {
            throw std::invalid_argument("invalid MQTT PINGRESP");
        }
        if (std::chrono::steady_clock::now() >= refreshAt_) {
            changes_.fields["binding"] = binding_;
        }
        actions.push_back(cancel(kPing));
        actions.push_back(timer(kKeepAlive, rules_->keepAlive_ * 500));
        return;
    }
    if (type == 3) {
        std::uint16_t id = 0;
        auto message = decodePublish(header, body, frame, input, id);
        const auto qos = message.qos;
        if (!qos) {
            publish(message, 0, actions);
            return;
        }
        if (auto previous = inbound_.find(id); previous != inbound_.end()) {
            if (!(header & 8) || previous->second.topic != message.topic || previous->second.payload != message.payload || previous->second.qos != qos) {
                throw std::invalid_argument("MQTT packet ID reused before acknowledgement");
            }
            if (qos == 2) {
                actions.push_back(send(acknowledgement(0x50, id)));
            }
            return;
        }
        if (inbound_.size() >= kMaxInflight) {
            throw std::invalid_argument("MQTT inflight limit exceeded");
        }
        std::size_t pendingBytes = message.frame->size();
        for (const auto& [pendingId, pending] : inbound_) {
            pendingBytes += pending.frame->size();
        }
        if (pendingBytes > 16 * kMaxPacket) {
            throw std::invalid_argument("MQTT pending receive bytes exceeded");
        }
        if (qos == 1) {
            auto digest = utils::sha256Hex(std::string_view(reinterpret_cast<const char*>(body.data()), body.size()));
            auto [it, inserted] = deliveries_.try_emplace(id);
            auto& delivery = it->second;
            if (!inserted && (header & 8) && delivery.get<"digest">().view() == digest) {
                if (delivery.get<"complete">()) {
                    actions.push_back(send(acknowledgement(0x40, id)));
                    return;
                }
                message.messageId = delivery.get<"seed">().view();
                message.time = delivery.get<"time">();
            } else {
                delivery.set<"digest">(std::move(digest)).set<"seed">(message.messageId).set<"time">(message.time).set<"complete">(false);
                changes_.fields["d" + std::to_string(id)] = ruvia::to_json(delivery);
            }
        } else {
            if (deliveries_.erase(id)) {
                changes_.fields["d" + std::to_string(id)] = {};
            }
            SavedPublish saved;
            saved.set<"header">(header).set<"body">(ruvia::base64_encode(ruvia::as_bytes(body))).set<"messageId">(message.messageId).set<"time">(message.time);
            changes_.fields["r" + std::to_string(id)] = ruvia::to_json(saved);
        }
        auto& pending = inbound_.emplace(id, std::move(message)).first->second;
        if (qos == 2) {
            actions.push_back(send(acknowledgement(0x50, id)));
        } else {
            publish(pending, id, actions);
        }
        return;
    }
    if (body.size() != 2) {
        throw std::invalid_argument("invalid MQTT acknowledgement length");
    }
    const auto id = readId(body);
    if (type == 6) {
        const auto found = inbound_.find(id);
        if (found == inbound_.end()) {
            actions.push_back(send(acknowledgement(0x70, id)));
            return;
        }
        if (found->second.qos != 2) {
            throw std::invalid_argument("unexpected MQTT PUBREL");
        }
        if (!found->second.released) {
            found->second.released = true;
            publish(found->second, id, actions);
        }
        return;
    }
    if (recoveringCommands_.contains(id)) {
        if (type == 5) {
            actions.push_back(send(acknowledgement(0x62, id)));
            return;
        }
        if (type != 7) {
            throw std::invalid_argument("unexpected recovered MQTT acknowledgement");
        }
        recoveringCommands_.erase(id);
        if (recoveringCommands_.empty()) {
            actions.push_back(cancel(kRecovery));
        }
        changes_.fields["s" + std::to_string(id)] = {};
        return;
    }
    const auto found = outbound_.find(id);
    if (found == outbound_.end()) {
        throw std::invalid_argument("unknown MQTT acknowledgement");
    }
    if (type == 5 && found->second.qos == 2) {
        found->second.released = true;
        actions.push_back(send(acknowledgement(0x62, id)));
        return;
    }
    if ((type == 4 && found->second.qos == 1) || (type == 7 && found->second.qos == 2 && found->second.released)) {
        if (type == 7 && !found->second.brokerAcknowledged) {
            changes_.fields["s" + std::to_string(id)] = {};
        }
        found->second.brokerAcknowledged = true;
        if (found->second.response && found->second.reply != ReplyState::Completed) {
            return;
        }
        actions.push_back(cancel(kCommandBase + id));
        if (found->second.reply != ReplyState::Completed) {
            actions.push_back({ .kind = ProtocolActionKind::CompleteCommand, .connectionId = connectionId_, .deviceId = found->second.deviceId, .commandId = found->second.commandId, .reason = "mqtt_broker_acknowledged" });
        }
        outbound_.erase(found);
        return;
    }
    throw std::invalid_argument("unexpected MQTT acknowledgement");
}

auto Session::publish(Inbound& message, std::uint16_t id, std::vector<ProtocolAction>& actions) -> void {
    utils::PayloadMessage payload(message.payload);
    std::optional<CommandResult> result;
    // 保留消息不能作为新指令的执行回执；一条 PUBLISH 最多结束一条指令。
    if (!(message.frame->front() & 1)) {
        for (const auto& [packetId, command] : outbound_) {
            if (!command.response || command.reply != ReplyState::Waiting || command.response->topic != message.topic) {
                continue;
            }
            try {
                const utils::PayloadRecord received(payload.json());
                bool matches = true;
                for (const auto& [field, expected] : command.matches) {
                    const auto value = received.field(field);
                    if (!value || *value != expected) {
                        matches = false;
                        break;
                    }
                }
                if (!matches) {
                    continue;
                }
                const auto code = received.field(command.response->codeField);
                const auto* number = code ? std::get_if<double>(&*code) : nullptr;
                if (!number || !std::isfinite(*number) || std::trunc(*number) != *number) {
                    continue;
                }
                if (result) {
                    result.reset();
                    break;
                }
                const bool success = *number == static_cast<double>(command.response->successCode);
                result.emplace(packetId, success, std::string(success ? "mqtt_device_result: " : "device_negative_ack: ") + (message.payload.size() <= 4096 ? message.payload : "code=" + service::utils::payloadScalarText(*code)));
            } catch (const std::invalid_argument&) { /* 无效关联字段不结束命令。 */
            }
        }
    }
    // 同一 PUBLISH 可以既是设备回执又包含多条遥测。即使 QoS 0，命令结果也必须等全部记录提交。
    auto* batch = id || result ? &batches_.emplace_back(PublicationBatch{ id, std::move(result) }) : nullptr;
    const auto firstAction = actions.size();
    std::vector<bool> covered;
    const MqttReportLayout* shape = nullptr;
    bool unambiguous = true;
    for (std::size_t i = 0; i < devices_.size(); ++i) {
        const auto& device = *devices_[i];
        message.sequence = 0;
        for (const auto& item : rules_->subscriptions_[i].reports) {
            if (!service::utils::mqtt::topicMatches(item.topic, message.topic)) {
                continue;
            }
            // Topic 身份不符时不解析载荷。
            if (item.layout.identitySource == "topic" && mqttReportTopicDeviceCode(item.layout, message.topic) != item.identifier) {
                continue;
            }
            // 不同的记录边界或身份字段不能按相同下标合并授权范围。
            const auto& layout = item.layout;
            if (!shape) {
                shape = &layout;
            } else if (shape->format != layout.format || shape->recordsPath != layout.recordsPath || shape->recordDelimiter != layout.recordDelimiter || shape->recordLength != layout.recordLength || shape->delimiter != layout.delimiter || shape->identitySource != layout.identitySource || shape->deviceCodeField != layout.deviceCodeField) {
                unambiguous = false;
            }
            try {
                for (const auto& record : decodeMqttReport(item.layout, message.topic, payload, item.identifier, device.timezone, message.time, &covered)) {
                    publishRecord(device, item, record, message, batch, actions);
                }
            } catch (const std::invalid_argument&) {
                // 仍完成握手，其他有效点值可入库，但原文不能导出。
                unambiguous = false;
            }
        }
    }
    const auto published = std::span(actions).subspan(firstAction);
    const bool complete = unambiguous && std::ranges::find(covered, false) == covered.end();
    // 未识别的记录不能借同包中另一台设备的权限对外返回。
    if (!published.empty() && (published.size() > 2 || !complete)) {
        auto scope = std::make_shared<message::PacketScope>();
        std::set<std::string_view> devices;
        for (auto& action : published) {
            if (action.kind == ProtocolActionKind::PublishParsed) {
                ++scope->records;
                action.parsed.packetScope = scope;
                devices.insert(action.deviceId);
            }
        }
        auto key = utils::sha256Hex(std::string_view(reinterpret_cast<const char*>(message.frame->data()), message.frame->size()));
        if (complete) {
            for (const auto device : devices) {
                scope->devices.emplace_back(device);
                key.push_back(':');
                key.append(device);
            }
        }
        scope->id = acquisitionIdentity(key, 0);
    }
    if (!batch) {
        return;
    }
    if (batch->remaining || batch != &batches_.front()) {
        if (batch->result) {
            outbound_.at(batch->result->id).reply = ReplyState::Committing;
            actions.push_back(cancel(kCommandBase + batch->result->id));
        }
    } else {
        // 无有效遥测也要握手，但不能越过之前尚未提交的上报。
        completeBatches(actions, 0);
    }
}

auto Session::publishRecord(const DeviceDefinition& device, const TargetRules::Report& item, const service::common::MqttReportRecord& record, Inbound& message, PublicationBatch* batch, std::vector<ProtocolAction>& actions) -> void {
    // 设备编码不符或设备时间无效的记录不进入业务流。
    if (record.deviceCode != item.identifier || !record.timeValid) {
        return;
    }
    auto report = message::makeReport("PUBLISH");
    auto& values = report->ensure<"values">();
    for (std::size_t index = 0; index < item.layout.points.size(); ++index) {
        const auto& value = record.values[index];
        if (!value) {
            continue;
        }
        if ((actions.size() / 2 + 1) * message.frame->size() > 16 * kMaxPacket) {
            throw std::length_error("MQTT batch exceeds receive budget");
        }
        const auto& point = item.layout.points[index];
        values.insert_or_assign(point.id)
            .set<"name">(point.name)
            .set<"value">(payloadScalarValue(*value))
            .set<"unit">(point.unit);
    }
    if (values.empty()) {
        return;
    }
    ProtocolAction action{ .kind = ProtocolActionKind::PublishParsed, .connectionId = connectionId_, .deviceId = device.id, .deviceCode = device.code, .publicationToken = batch ? ++publicationId_ : 0 };
    action.parsed = { .causationId = message.messageId, .linkId = linkId_, .deviceId = device.id, .modelId = device.modelId, .deviceCode = device.code, .protocol = "MQTT", .connectionId = connectionId_, .occurredAtMs = message.time, .observedAtMs = record.occurredAtMs, .storagePolicy = device.storagePolicy, .storageIntervalSeconds = device.storageIntervalSeconds, .onlineWindowMs = device.onlineTimeout * 1000, .report = std::move(report), .rawPayloads = { message.frame } };
    // A TCP read can contain multiple PUBLISH packets. Preserve the original input
    // identity and distinguish packet, device and batch record across a reconnect.
    action.parsed.acquisitionId = batch && batch->id ? acquisitionIdentity(message.messageId + ":" + std::to_string(batch->id) + ":" + device.id, ++message.sequence)
                                                     : acquisitionIdentity(connectionId_, ++acquisitionSequence_);
    if (batch) {
        publications_.emplace(action.publicationToken, batch);
        ++batch->remaining;
    }
    actions.push_back(std::move(action));
    actions.push_back({ .kind = ProtocolActionKind::BindDevice, .connectionId = connectionId_, .deviceId = device.id, .deviceCode = device.code });
}

auto Factory::packetForLogging(std::span<const std::uint8_t> bytes) const -> std::vector<std::uint8_t> {
    // CONNECT 可能携带认证信息；日志只保留固定头，不记录其负载。
    if (!bytes.empty() && (bytes[0] >> 4) == 1) {
        return { 0x10, 0 };
    }
    return { bytes.begin(), bytes.end() };
}

} // namespace service::collector::mqtt
