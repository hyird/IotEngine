#include "service/modules/protocol/protocol.service.h"

namespace service::protocol {

void ProtocolService::validateMqttDeviceValues(const ruvia::json_value& config, const ruvia::json_value& values) {
    const auto typed = std::move(ruvia::parse_json<MqttConfig>(config.view())).value();
    (void)service::common::mqttDeviceIdentifier(typed.get<"identityProperty">().view(), values);
    if (const auto& properties = typed.get<"parameters">()) {
        for (const auto& property : *properties) {
            const auto value = values.get<ruvia::json_value>(property.get<"name">().view()).take_value();
            if (value && !service::common::deviceParameterValueMatches(property.get<"dataType">().view(), *value)) {
                throw std::invalid_argument("固有属性类型不匹配: " + std::string(property.get<"name">().view()));
            }
        }
    }
    for (const auto& report : service::common::mqttReportConfigurations(config)) {
        const auto parsed = std::move(ruvia::json_value::parse(std::string_view(report))).value();
        if (const auto topic = parsed.get<ruvia::string>("topic").take_value()) {
            (void)service::common::mqttPropertyTopic(topic->view(), values);
        }
    }
    if (const auto& topic = typed.get<"commandTopic">(); topic && !topic->view().empty()) {
        (void)service::common::mqttPropertyTopic(topic->view(), values);
    }
    if (const auto& commands = typed.get<"commands">()) {
        for (const auto& command : *commands) {
            (void)service::common::mqttPropertyTopic(command.get<"topic">().view(), values, true);
            if (const auto& response = command.get<"response">()) {
                (void)service::common::mqttPropertyTopic(response->get<"topic">().view(), values);
            }
        }
    }
}

void ProtocolService::validateConfig(std::string_view protocol, const ruvia::json_value& config, bool complete) {
    if (!config.is_object()) {
        service::common::fail(16004, "config 必须是对象", 400);
    }
    for (const auto field : { "registers", "areas", "points" }) {
        if (const auto points = config.get<ruvia::json_value>(field).take_value(); points && !nativePointsWithoutConversion(*points)) {
            service::common::fail(16004, "原生点位不支持倍率和偏移，请使用派生值表达式", 400);
        }
    }
    const auto common = parseConfig<ProtocolConfigCommon>(config, { { "storageInterval", kStorageIntervalRetired }, { "storagePolicy", kStoragePolicyInvalid.view() }, { "deviceParameters", "固有属性请在设备管理中配置" } }, "config 必须是对象");
    if (common.is_present<"storageInterval">()) {
        service::common::fail(16004, kStorageIntervalRetired, 400);
    }
    if (complete && !common.get<"storagePolicy">()) {
        service::common::fail(16004, "配置的 storagePolicy 不能为空", 400);
    }
    if (common.is_present<"deviceParameters">()) {
        service::common::fail(16004, "固有属性请在设备管理中配置", 400);
    }
    validateTiming(config);
    const auto parameters = parseConfig<service::common::DeviceParameterConfiguration>(config, {}, "固有属性定义须为数组", false);

    if (const auto& definitions = parameters.get<"parameters">()) {
        try {
            service::common::validateDeviceParameterDefinitions(*definitions);
        } catch (const std::invalid_argument& error) {
            service::common::fail(16004, error.what(), 400);
        }
    }
    if (protocol == "MQTT") {
        if (complete) {
            validateMqtt(config);
        }
    } else if (protocol == "SL651") {
        validateSl651(config, complete);
    } else if (protocol == "MC") {
        validateMc(config);
    } else if (protocol == "FINS") {
        validateFins(config);
    } else if (protocol == "DLT645") {
        validateDlt645(config);
    } else if (protocol == "S7") {
        validateS7(config, complete);
    } else if (protocol == "Modbus") {
        validateModbus(config, complete);
    } else if (protocol == "ExternalIO") {
        validateExternalIo(config, complete);
    }
}

void ProtocolService::validateTiming(const ruvia::json_value& config) {
    constexpr std::string_view readInterval = "采集间隔 readInterval 须为 1-3600 秒整数";
    constexpr std::string_view fastReadDuration = "写入后快读时长 commandFastReadDuration 须为 0-3600 秒整数";
    constexpr std::string_view fastReadInterval = "快读间隔 commandFastReadInterval 须为 1-3600 秒整数";
    constexpr std::string_view storageInterval = "存储间隔 storageIntervalSeconds 须为 0-86400 秒整数";
    const auto typed = parseConfig<ProtocolTimingConfig>(config, { { "readInterval", readInterval }, { "commandFastReadDuration", fastReadDuration }, { "commandFastReadInterval", fastReadInterval }, { "storageIntervalSeconds", storageInterval } }, "config 必须是对象");
    if (!numberValid(typed.get<"readInterval">(), kReadInterval)) {
        fail(readInterval);
    }
    if (!numberValid(typed.get<"commandFastReadDuration">(), kCommandFastReadDuration)) {
        fail(fastReadDuration);
    }
    if (!numberValid(typed.get<"commandFastReadInterval">(), kCommandFastReadInterval)) {
        fail(fastReadInterval);
    }
    if (!numberValid(typed.get<"storageIntervalSeconds">(), kStorageIntervalSeconds)) {
        fail(storageInterval);
    }
}

bool ProtocolService::validateDerivedPoints(const ruvia::json_value& config, std::span<const ruvia::json_value> sources) {
    const auto parsed = parseLastValue<DerivedPointsConfig>(config);
    if (!parsed) {
        const auto points = config.get<ruvia::json_value>("derivedPoints").take_value();
        if (points && !points->is_array()) {
            service::common::fail(16004, "derivedPoints 必须是数组", 400);
        }
        bool objects = true;
        if (points) {
            (void)points->for_each_element([&](const ruvia::json_value& point) {
                objects = point.is_object();
                return objects;
            });
        }
        if (!objects) {
            fail(kDerivedPointsLimit);
        }
        service::common::fail(16004, structureMessage<DerivedPointsConfig>(config, { { "pointVisibility", "点位显示设置必须是标识到布尔值的映射" } }, "派生点字段无效"), 400);
    }
    const auto& points = parsed->get<"derivedPoints">();
    if (points) {
        std::set<std::string, std::less<>> ids;
        for (const auto& point : *points) {
            validateDerivedPoint(point, ids);
        }
    }
    bool hasDerivedPoints = false;
    try {
        const auto ordered = service::common::orderDerivedPoints(config, sources);
        if (ordered.size() > 32) {
            fail(kDerivedPointsLimit);
        }
        hasDerivedPoints = !ordered.empty();
    } catch (const service::common::DerivedPointError& error) {
        switch (error.code()) {
            case service::common::DerivedPointErrorCode::malformed:
                service::common::fail(16004, "派生点字段无效", 400);
            case service::common::DerivedPointErrorCode::duplicateId:
                service::common::fail(16004, "派生点标识无效或重复", 400);
            case service::common::DerivedPointErrorCode::physicalIdConflict:
                service::common::fail(16004, "派生点标识不能与采集点重复", 400);
            case service::common::DerivedPointErrorCode::sourceIdConflict:
                service::common::fail(16004, "不同采集来源的点位标识不能重复", 400);
            case service::common::DerivedPointErrorCode::unknownInput:
                service::common::fail(16004, "派生点引用的采集点不存在或不是上行点", 400);
            case service::common::DerivedPointErrorCode::cycle:
                service::common::fail(16004, "派生点存在循环依赖", 400);
        }
        throw;
    }
    if (const auto& visibility = parsed->get<"pointVisibility">(); visibility && !pointVisibilityValid(*visibility)) {
        service::common::fail(16004, "点位显示设置必须是标识到布尔值的映射", 400);
    }
    return hasDerivedPoints;
}

void ProtocolService::validateMqttTopicProperties(std::string_view topic, const ruvia::array<service::common::DeviceParameterDefinition>& properties, bool controlPoints) {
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

void ProtocolService::validateProtocol(std::string_view protocol) {
    if (protocol != "SL651" && protocol != "Modbus" && protocol != "S7" &&
        protocol != "MC" && protocol != "FINS" && protocol != "DLT645" && protocol != "MQTT" && protocol != "ExternalIO") {
        service::common::fail(16003, "不支持的协议类型", 400);
    }
}

ruvia::task<std::optional<ProtocolService::EdgeDerivedGap>> ProtocolService::deviceEdgeDerivedGap(ruvia::db_transaction& transaction, std::string_view deviceId) {
    const auto rows = co_await edgeDerivedDevices(transaction, deviceId, {});
    for (const auto& row : rows) {
        std::vector<service::common::DerivedPoint> points = service::common::decodeDerivedPoints(std::move(ruvia::json_value::parse(row[4].template as<std::string_view>().value_or("{}"))).value());
        const auto append = [&](std::optional<std::string_view> config) {
            auto more = service::common::decodeDerivedPoints(std::move(ruvia::json_value::parse(config.value_or("{}"))).value());
            points.insert(points.end(), std::make_move_iterator(more.begin()), std::make_move_iterator(more.end()));
        };
        if (row[5].template as<std::string_view>() && row[5].template as<std::string_view>() != row[3].template as<std::string_view>()) {
            append(row[6].template as<std::string_view>());
        }
        append(row[7].template as<std::string_view>());
        if (auto gap = edgeDerivedGap(row, points)) {
            co_return gap;
        }
    }
    co_return std::nullopt;
}

std::string_view ProtocolService::externalIoModel(const ExternalIoConfig& config) {
    const auto& model = config.get<"edgeNodeModel">();
    return model ? model->view() : kLegacyExternalIoModel;
}

std::string ProtocolService::externalIoConfigJson(std::string_view text) {
    const auto config = std::move(ruvia::json_value::parse(text)).value();
    if (config.get<ruvia::string>("edgeNodeModel").take_value()) {
        return std::string(text);
    }
    std::string result = "{\"edgeNodeModel\":" + service::utils::jsonQuoted(kLegacyExternalIoModel);
    (void)config.for_each_field([&](std::string_view key, const ruvia::json_value& value) {
        if (key == "edgeNodeModel") {
            return true;
        }
        result += ',' + service::utils::jsonQuoted(key) + ':' + std::string(value.view());
        return true;
    });
    return result + '}';
}

ruvia::array<ExternalIoHardwareModel> ProtocolService::externalIoModels() {
    ruvia::array<ExternalIoHardwareModel> result{};
    ruvia::array<ExternalIoHardwareChannel> channels{};
    for (const auto& range : kEcm30IoChannels) {
        for (int index = 0; index < range.count; ++index) {
            channels.emplace_back().set<"channel">(std::string(range.prefix) + std::to_string(index)).set<"kind">(range.kind).set<"controllable">(range.kind == "DO");
        }
    }
    result.emplace_back().set<"model">(kLegacyExternalIoModel).set<"channels">(std::move(channels));
    return result;
}

void ProtocolService::validateExternalIoCapability(const ExternalIoConfig& model, std::string_view nodeModel, const ruvia::json_value& capability) {
    if (externalIoModel(model) != nodeModel) {
        service::common::fail(16010, "外部 IO 方案的边缘节点型号不匹配", 400);
    }
    const auto io = capability.get<ruvia::json_value>("externalIo").take_value();
    const auto channels = io ? io->get<ruvia::json_value>("channels").take_value() : std::nullopt;
    const auto& points = model.get<"points">();
    if (!io || !static_cast<bool>(io->get<bool>("supported").take_value().value_or(false)) || !channels || !points || points->empty()) {
        service::common::fail(16010, "节点不支持该外部 IO 方案，请检查固件能力和方案点位", 400);
    }
    for (const auto& point : *points) {
        bool supported = false;
        (void)channels->for_each_element([&](const ruvia::json_value& channel) {
            const auto name = channel.get<ruvia::string>("channel").take_value();
            const auto kind = channel.get<ruvia::string>("kind").take_value();
            if (name && kind && name->view() == point.get<"channel">().view() && kind->view() == point.get<"kind">().view()) {
                supported = kind->view() != "DO" || static_cast<bool>(channel.get<bool>("controllable").take_value().value_or(false));
            }
            return true;
        });
        if (!supported) {
            service::common::fail(16010, "节点不支持方案中的 IO 通道或输出控制能力", 400);
        }
    }
}

void ProtocolService::validateExternalIo(const ruvia::json_value& config, bool complete) {
    const auto model = parseConfig<ExternalIoConfig>(config, { { "points", "外部 IO 点位配置无效" } }, "外部 IO 配置无效");
    if (externalIoModel(model) != kLegacyExternalIoModel) {
        fail("不支持该边缘节点型号的外部 IO");
    }
    const auto& points = model.get<"points">();
    if (complete && !points) {
        fail("外部 IO 点位配置无效");
    }
    if (!points) {
        return;
    }
    std::set<std::string, std::less<>> ids, channels;
    for (const auto& point : *points) {
        std::string id(point.get<"id">().view());
        std::ranges::transform(id, id.begin(), [](unsigned char value) {
            return static_cast<char>(std::tolower(value));
        });
        if (id != point.get<"id">().view()) {
            fail("外部 IO 点位标识必须使用小写 UUID");
        }
        if (!ids.insert(std::move(id)).second) {
            fail("外部 IO 点位标识重复");
        }
        const auto kind = point.get<"kind">().view();
        const auto channel = point.get<"channel">().view();
        const auto prefix = kind == "AI" ? "AI" : kind == "DO" ? "do"
                                                               : "di";
        if (!channel.starts_with(prefix) || channel.size() <= 2 ||
            !std::ranges::all_of(channel.substr(2), [](char value) {
                return value >= '0' && value <= '9';
            })) {
            fail("外部 IO 通道与点位类型不匹配");
        }
        if (!channels.emplace(channel).second) {
            fail("外部 IO 通道重复");
        }
        const auto range = std::ranges::find(kEcm30IoChannels, kind, &ExternalIoChannelRange::kind);
        int number = -1;
        const auto parsed = std::from_chars(channel.data() + 2, channel.data() + channel.size(), number);
        if (range == kEcm30IoChannels.end() || parsed.ec != std::errc{} || number < 0 || number >= range->count || channel != std::string(range->prefix) + std::to_string(number)) {
            fail("该边缘节点型号不支持所选 IO 通道");
        }
        if (const auto& unit = point.get<"unit">(); unit && !unit->view().empty() &&
            (point.get<"kind">().view() != "AI" || (unit->view() != "uA" && unit->view() != "mA"))) {
            fail("AI 单位须为 mA 或旧版 uA，DI 和 DO 不设置单位");
        }
    }
}

void ProtocolService::validateName(std::string_view name) {
    if (name.empty() || name.size() > 64) {
        service::common::fail(16002, "配置名称长度必须在 1 - 64 之间", 400);
    }
}

void ProtocolService::validateMqtt(const ruvia::json_value& config) {
    if (config.get<ruvia::json_value>("reports").take_value()) {
        std::vector<std::string> reports;
        try {
            reports = service::common::mqttReportConfigurations(config);
        } catch (const std::invalid_argument& error) {
            service::common::fail(16004, error.what(), 400);
        }
        for (const auto& wire : reports) {
            const auto single = std::move(ruvia::json_value::parse(std::string_view(wire))).value();

            validateConfig("MQTT", single, true);
        }
        return;
    }
    const auto typed = parseConfig<MqttConfig>(config, {}, "MQTT 配置字段类型无效", false);
    const auto& definitions = typed.get<"parameters">();
    const auto identityProperty = typed.get<"identityProperty">().view();
    if (!definitions || std::none_of(definitions->begin(), definitions->end(), [&](const auto& property) {
            return property.template get<"name">().view() == identityProperty && property.template get<"dataType">().view() == "STRING";
        })) {
        service::common::fail(16004, "请选择文本类型的固有属性作为设备标识符", 400);
    }
    const auto& topic = typed.get<"topic">();
    if (!topic) {
        service::common::fail(16004, "MQTT Topic 过滤器无效", 400);
    }
    const auto& commandTopic = typed.get<"commandTopic">();
    const auto& commands = typed.get<"commands">();
    if (commands && ((commandTopic && !commandTopic->view().empty()) || (typed.get<"commandTemplate">() && !typed.get<"commandTemplate">()->view().empty()))) {
        service::common::fail(16004, "控制消息最多 32 条，且不能与旧版单条控制配置同时使用", 400);
    }
    const auto& codeField = typed.get<"deviceCodeField">();
    const auto& recordsPath = typed.get<"recordsPath">();
    const auto format = typed.get<"payloadFormat">() ? typed.get<"payloadFormat">()->view() : std::string_view("json");
    const auto identity = typed.get<"identitySource">() ? typed.get<"identitySource">()->view() : (codeField && !codeField->view().empty() ? std::string_view("payload") : std::string_view("bound"));
    if (identity == "payload" && (!codeField || codeField->view().empty())) {
        service::common::fail(16004, "负载识别需要设备标识字段", 400);
    }
    if (identity == "bound" && topic->view().find_first_of("+#") != std::string_view::npos) {
        service::common::fail(16004, "通配 Topic 需要从 Topic 或负载识别设备", 400);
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
    try {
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
    } catch (const std::invalid_argument& error) {
        service::common::fail(16004, error.what(), 400);
    }
    const auto& points = typed.get<"points">();
    if (!points) {
        service::common::fail(16004, "MQTT 点位配置无效", 400);
    }
    std::set<std::string> ids, fields;
    std::map<std::string, bool, std::less<>> templatePoints;
    for (const auto& point : *points) {
        const auto name = point.get<"name">().view(), field = point.get<"field">().view();
        if (!ids.emplace(point.get<"id">().view()).second ||
            (field.empty() && (format != "json" || !typed.get<"reportTemplate">())) ||
            (!field.empty() && (!fields.emplace(field).second || (codeField && codeField->view() == field)))) {
            fail(kMqttPointInvalid);
        }
        if (!templatePoints.emplace(std::string(name), point.get<"writable">().value_or(false)).second) {
            service::common::fail(16004, "MQTT 点位名称重复", 400);
        }
        try {
            if (!field.empty()) {
                validateSelector(field);
            }
        } catch (const std::invalid_argument& error) {
            service::common::fail(16004, error.what(), 400);
        }
        if (const auto& enums = point.get<"enumValues">(); enums) {
            std::set<std::string> inputs, outputs;
            for (const auto& value : *enums) {
                const auto input = value.get<"input">().view(), output = value.get<"output">().view();
                const auto converted = service::utils::convertPayloadValue(service::utils::PayloadScalar{ std::string(output) }, point.get<"dataType">().view());
                if (!inputs.emplace(input).second || !converted || !outputs.emplace(service::utils::payloadScalarJson(*converted)).second) {
                    fail(kMqttEnumInvalid);
                }
            }
        }
        if (point.get<"writable">().value_or(false) &&
            !commands && (!commandTopic || commandTopic->view().empty())) {
            service::common::fail(16004, "可写 MQTT 点位需要指令 Topic", 400);
        }
    }
    try {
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
                    fail(kMqttCommandInvalid);
                }
                validateMqttTopicProperties(message.get<"topic">().view(), *definitions, true);
                const auto parsed = validateTemplate(message.get<"templateText">().view());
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
                for (const auto& point : *points) {
                    if (parsed.references("$point:" + std::string(point.get<"name">().view())) || topicNames.contains(point.get<"name">().view())) {
                        referenced.emplace(point.get<"id">().view());
                    }
                }
                if (referenced.empty()) {
                    throw std::invalid_argument("控制消息至少需要引用一个属性");
                }
                if (const auto& response = message.get<"response">(); response) {
                    validateMqttTopicProperties(response->get<"topic">().view(), *definitions);
                    std::set<std::string> selectors;
                    bool matchesId = false;
                    const utils::PayloadRecord source(message.get<"templateText">().view(), "json", ",");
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
                            for (const auto& point : *points) {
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
                    for (const auto& point : *points) {
                        if (point.get<"id">().view() == id.view()) {
                            requiredValues.emplace("$point:" + std::string(point.get<"name">().view()), "null");
                        }
                    }
                }
                for (const auto& point : *points) {
                    if (topicNames.contains(point.get<"name">().view()) && !requiredIds.contains(point.get<"id">().view())) {
                        throw std::invalid_argument("控制 Topic 中的属性必须设为必填");
                    }
                }
                // 数组不能省略下标；对象字段可以省略，且不补造值。
                (void)parsed.render(requiredValues);
                writableIds.insert(referenced.begin(), referenced.end());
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
        (void)service::common::mqttReportTimeField(typed);
    } catch (const std::invalid_argument& error) {
        service::common::fail(16004, error.what(), 400);
    }
}

void ProtocolService::validateSl651(const ruvia::json_value& config, bool complete) {
    const auto typed = parseConfig<Sl651Config>(config, {}, kSl651Invalid.view());
    const auto& funcs = typed.get<"funcs">();
    if (complete && (!typed.get<"responseMode">() || !funcs)) {
        fail(kSl651Invalid);
    }
    if (!funcs) {
        return;
    }
    for (const auto& function : *funcs) {
        if (!function.get<"funcCode">()) {
            fail(kSl651DefinitionInvalid);
        }
        for (const auto* elements : { &function.get<"elements">(), &function.get<"responseElements">() }) {
            if (!*elements) {
                continue;
            }
            for (const auto& element : **elements) {
                if (!sl651ElementValid(element)) {
                    fail(kSl651DefinitionInvalid);
                }
            }
        }
    }
}

bool ProtocolService::sl651ElementValid(const Sl651Element& element) {
    if (element.is_present<"guideHex">() || element.is_present<"byteOffset">()) {
        return false;
    }
    const auto& lengthValue = element.get<"length">();
    const auto& digitsValue = element.get<"digits">();
    const auto& encoding = element.get<"encode">();
    const auto length = lengthValue ? kSl651Length.value(*lengthValue) : std::nullopt;
    const auto digits = digitsValue ? kSl651Digits.value(*digitsValue) : std::nullopt;
    if (!encoding || !length || !digits) {
        return false;
    }
    const auto& position = element.get<"position">();
    if (element.get<"positionMode">() && element.get<"positionMode">()->view() == "OFFSET") {
        const auto offset = position ? kSl651ByteOffset.value(*position) : std::nullopt;
        return offset && *length >= 1 && *offset + *length <= 8388608;
    }
    const auto guide = position ? position->get<ruvia::string>() : std::nullopt;
    if (!guide || !(HexText{ .minimum = 4, .maximum = 4 }(*guide) || HexText{ .minimum = 6, .maximum = 6 }(*guide))) {
        return false;
    }
    const auto hexByte = [](std::string_view text) {
        unsigned value = 0;
        (void)std::from_chars(text.data(), text.data() + text.size(), value, 16);
        return value;
    };
    const auto guideText = guide->view();
    const auto lead = hexByte(guideText.substr(0, 2));
    if ((lead == 0xFF) != (guideText.size() == 6)) {
        return false;
    }
    const auto definition = hexByte(guideText.substr(guideText.size() - 2));
    if (lead < 0xF0 || lead == 0xFF) {
        return *length > 0 && *length == (definition >> 3) && (encoding->view() != "BCD" || *digits == (definition & 7));
    }
    if (definition != lead) {
        return false;
    }
    if (lead == 0xF0) {
        return *length == 5;
    }
    if (lead == 0xF1) {
        return *length == 6;
    }
    return lead == 0xF2 || lead == 0xF3 || *length > 0;
}

std::int64_t ProtocolService::industrialWidth(std::string_view type) {
    if (type == "BOOL" || type == "INT16" || type == "UINT16") {
        return 1;
    }
    return type == "INT64" || type == "UINT64" || type == "DOUBLE" ? 4 : 2;
}

void ProtocolService::validateMc(const ruvia::json_value& config) {
    const auto typed = parseIndustrial<McConfig>(config);
    const auto& connection = *typed.get<"connection">();
    if (!numberValid(connection.get<"network">(), kMcByte) || !numberValid(connection.get<"station">(), kMcByte) ||
        !numberValid(connection.get<"moduleIo">(), kMcModuleIo) || !numberValid(connection.get<"multidrop">(), kMcByte) ||
        !numberValid(connection.get<"monitoringTimer">(), kMcMonitoringTimer)) {
        fail(kMcConnectionInvalid);
    }
    std::set<std::string, std::less<>> ids;
    for (const auto& point : *typed.get<"points">()) {
        requireIndustrialPoint(point, ids);
        const auto& area = point.get<"area">();
        const auto address = point.get<"address">() ? kMcAddress.value(*point.get<"address">()) : std::nullopt;
        if (!area || !numberValid(point.get<"decimals">(), kPointDecimals) || !address) {
            fail(kIndustrialPointInvalid);
        }
        const auto type = point.get<"dataType">()->view();
        const bool bits = type == "BOOL";
        const auto areaName = area->view();
        const bool bitArea = areaName == "M" || areaName == "X" || areaName == "Y" || areaName == "B" || areaName == "L" ||
            areaName == "F" || areaName == "V" || areaName == "S" || areaName == "TS" || areaName == "CS";
        if ((bits && !bitArea) || *address + industrialWidth(type) * (bitArea && !bits ? 16 : 1) - 1 > kMcAddress.maximum) {
            fail(kIndustrialPointInvalid);
        }
    }
}

void ProtocolService::validateFins(const ruvia::json_value& config) {
    const auto typed = parseIndustrial<FinsConfig>(config);
    const auto& connection = *typed.get<"connection">();
    if (!numberValid(connection.get<"destinationNetwork">(), kFinsNetwork) || !numberValid(connection.get<"sourceNetwork">(), kFinsNetwork) ||
        !numberValid(connection.get<"destinationNode">(), kFinsNode) || !numberValid(connection.get<"sourceNode">(), kFinsNode) ||
        !numberValid(connection.get<"destinationUnit">(), kFinsUnit) || !numberValid(connection.get<"sourceUnit">(), kFinsUnit)) {
        fail("FINS 路由参数无效");
    }
    std::set<std::string, std::less<>> ids;
    for (const auto& point : *typed.get<"points">()) {
        requireIndustrialPoint(point, ids);
        const auto address = point.get<"address">() ? kFinsAddress.value(*point.get<"address">()) : std::nullopt;
        const auto bit = point.get<"bit">() ? kFinsBit.value(*point.get<"bit">()) : std::nullopt;
        if (!point.get<"area">() || !numberValid(point.get<"decimals">(), kPointDecimals) || !address || (point.get<"bit">() && !bit)) {
            fail(kIndustrialPointInvalid);
        }
        const auto type = point.get<"dataType">()->view();
        const bool bits = type == "BOOL";
        if ((!bits && bit && *bit != 0) || *address + (bits ? 0 : industrialWidth(type) - 1) > kFinsAddress.maximum) {
            fail(kIndustrialPointInvalid);
        }
    }
}

void ProtocolService::validateDlt645(const ruvia::json_value& config) {
    const auto typed = parseIndustrial<Dlt645Config>(config);
    const auto& connection = *typed.get<"connection">();
    if (!numberValid(connection.get<"wakeupBytes">(), kDlt645WakeupBytes)) {
        fail(kDlt645ConnectionInvalid);
    }
    const auto text = [](const std::optional<ruvia::string>& value, std::string_view fallback = {}) {
        return value ? value->view() : fallback;
    };
    const auto version = text(connection.get<"version">(), "2007");
    std::set<std::string, std::less<>> ids;
    for (const auto& point : *typed.get<"points">()) {
        requireIndustrialPoint(point, ids);
        const auto& identifier = point.get<"identifier">();
        const auto length = point.get<"length">() ? kDlt645Length.value(*point.get<"length">()) : std::nullopt;
        if (!identifier || identifier->view().size() != (version == "1997" ? 4u : 8u) || !length ||
            (point.get<"dataType">()->view() != "HEX" && *length > 8) || !numberValid(point.get<"digits">(), kDlt645Digits)) {
            fail(kIndustrialPointInvalid);
        }
        if (point.get<"writable">() && static_cast<bool>(*point.get<"writable">()) &&
            (text(connection.get<"writePassword">()).size() != 8 ||
             (version == "2007" && text(connection.get<"operatorCode">()).size() != 8) ||
             *length > (version == "2007" ? 38 : 44))) {
            fail(kIndustrialPointInvalid);
        }
    }
}

void ProtocolService::validateS7(const ruvia::json_value& config, bool complete) {
    constexpr std::string_view pollInterval = "S7 配置不允许 pollInterval，请使用 readInterval";
    const auto typed = parseConfig<S7Config>(config, { { "pollInterval", pollInterval } }, kS7Invalid.view());
    const auto& connection = typed.get<"connection">();
    const auto& areas = typed.get<"areas">();
    if ((complete && (!typed.get<"plcModel">() || !connection || !areas)) ||
        (connection && (!numberValid(connection->get<"handshakeTimeout">(), kS7ProbeTimeout) || !numberValid(connection->get<"directProbeTimeout">(), kS7ProbeTimeout)))) {
        fail(kS7Invalid);
    }
    if (typed.is_present<"pollInterval">()) {
        fail(pollInterval);
    }
    if (!areas) {
        return;
    }
    for (const auto& area : *areas) {
        const auto& start = area.get<"start">();
        const auto& size = area.get<"size">();
        if (!area.get<"id">() || !area.get<"name">() || !area.get<"area">() || !start || !kS7Start(*start) || !size || !kS7Size(*size) ||
            !numberValid(area.get<"startBit">(), kS7StartBit) || !numberValid(area.get<"decimals">(), kPointDecimals)) {
            fail(kS7AreaInvalid);
        }
        if (area.get<"area">()->view() == "DB" && (!area.get<"dbNumber">() || !kS7DbNumber(*area.get<"dbNumber">()))) {
            fail(kS7AreaInvalid);
        }
    }
}

void ProtocolService::validateModbus(const ruvia::json_value& config, bool complete) {
    constexpr std::string_view registersInvalid = "Modbus 配置的 registers 必须是数组";
    constexpr std::string_view pollInterval = "Modbus 配置不允许 pollInterval，请使用 readInterval";
    const auto typed = parseConfig<ModbusConfig>(config, { { "byteOrder", kModbusByteOrderInvalid.view() }, { "registers", registersInvalid }, { "packet", "Modbus 配置的 packet 必须是对象" }, { "pollInterval", pollInterval } }, registersInvalid);
    if (complete && !typed.get<"byteOrder">()) {
        fail(kModbusByteOrderInvalid);
    }
    const auto& registers = typed.get<"registers">();
    if (complete && !registers) {
        fail(registersInvalid);
    }
    if (const auto& packet = typed.get<"packet">()) {
        if (!numberValid(packet->get<"mergeGap">(), kModbusMergeGap)) {
            fail("Modbus 配置的 packet.mergeGap 无效");
        }
        if (!numberValid(packet->get<"maxQuantity">(), kModbusMaxQuantity)) {
            fail("Modbus 配置的 packet.maxQuantity 无效");
        }
    }
    if (typed.is_present<"pollInterval">()) {
        fail(pollInterval);
    }
    if (!registers) {
        return;
    }
    for (const auto& entry : *registers) {
        const auto& address = entry.get<"address">();
        const auto& quantity = entry.get<"quantity">();
        if (!entry.get<"id">() || !entry.get<"name">() || !entry.get<"registerType">() || !entry.get<"dataType">() ||
            !address || !kModbusAddress(*address) || !quantity || !kModbusQuantity(*quantity)) {
            fail(kModbusRegisterInvalid);
        }
        if (!numberValid(entry.get<"decimals">(), kModbusDecimals)) {
            fail("Modbus 寄存器 decimals 无效");
        }
    }
}

void ProtocolService::validateDerivedPoint(const DerivedPointDefinition& point, std::set<std::string, std::less<>>& ids) {
    const auto& id = point.get<"id">();
    if (!id) {
        fail(kDerivedIdInvalid);
    }
    if (!ids.emplace(id->view()).second) {
        service::common::fail(16004, "派生点标识无效或重复", 400);
    }
    if (!point.get<"name">()) {
        service::common::fail(16004, "派生点字段无效: name", 400);
    }
    const auto& kind = point.get<"kind">();
    if (!kind) {
        service::common::fail(16004, "派生点字段无效: kind", 400);
    }
    const auto& valueType = point.get<"valueType">();
    if (!valueType) {
        service::common::fail(16004, "派生点字段无效: valueType", 400);
    }
    const auto& dataType = point.get<"dataType">();
    const auto type = dataType ? dataType->view() : (valueType->view() == "boolean" ? std::string_view("BOOL") : std::string_view("FLOAT64"));
    if ((type == "BOOL") != (valueType->view() == "boolean")) {
        service::common::fail(16004, "派生点数据类型与结果类型不一致", 400);
    }
    if (point.get<"rounding">() && !service::common::derivedIntegerType(type)) {
        service::common::fail(16004, "只有整数派生点可以设置四舍五入或截断", 400);
    }
    const bool formula = kind->view() == "expression";
    const auto& expression = point.get<"expression">();
    if (formula && (!expression || expression->view().empty())) {
        service::common::fail(16004, "派生点字段无效: expression", 400);
    }
    if (!formula && (point.get<"windowSeconds">().value_or(0) == 0 || valueType->view() != "number")) {
        service::common::fail(16004, "窗口派生点需要时间窗口和数值结果类型", 400);
    }
    const auto& inputs = point.get<"inputs">();
    if (!inputs) {
        service::common::fail(16004, "派生点必须绑定输入点", 400);
    }
    std::set<std::string, std::less<>> names;
    try {
        for (const auto& input : *inputs) {
            const auto& alias = input.get<"alias">();
            if (!alias) {
                service::common::fail(16004, "派生点字段无效: alias", 400);
            }
            if (!input.get<"pointId">()) {
                service::common::fail(16004, "派生点字段无效: pointId", 400);
            }
            const std::string name(alias->view());
            if (utils::Expression::reservedName(name)) {
                service::common::fail(16004, "派生点输入变量名不能使用公式保留名: " + name, 400);
            }
            const utils::Expression variable(name);
            if (variable.variables() != std::vector<std::string>{ name } || !names.insert(name).second) {
                service::common::fail(16004, "派生点输入绑定无效", 400);
            }
        }
        if (formula) {
            const utils::Expression compiled(expression->view());
            for (const auto& name : compiled.variables()) {
                if (!names.contains(name)) {
                    service::common::fail(16004, "公式包含未绑定变量: " + name, 400);
                }
            }
        } else {
            const auto& source = point.get<"sourceAlias">();
            if (!source || source->view().empty() || source->view().size() > 32) {
                service::common::fail(16004, "派生点字段无效: sourceAlias", 400);
            }
            if (!names.contains(source->view())) {
                service::common::fail(16004, "窗口计算的输入点未绑定", 400);
            }
        }
        if (const auto& rules = point.get<"unitRules">()) {
            for (const auto& rule : *rules) {
                const auto& condition = rule.get<"condition">();
                if (!condition) {
                    service::common::fail(16004, "派生点字段无效: condition", 400);
                }
                const utils::Expression compiled(condition->view());
                for (const auto& name : compiled.variables()) {
                    if (!names.contains(name)) {
                        service::common::fail(16004, "单位条件包含未绑定变量: " + name, 400);
                    }
                }
            }
        }
    } catch (const std::invalid_argument& error) {
        service::common::fail(16004, error.what(), 400);
    }
    const bool conditional = point.get<"unitMode">() && point.get<"unitMode">()->view() == "conditional";
    const bool ruled = point.get<"unitRules">() && !point.get<"unitRules">()->empty();
    if (conditional != ruled) {
        service::common::fail(16004, "条件单位必须设置规则，固定单位不得保留条件", 400);
    }
}

ExpressionTestResult ProtocolService::testExpression(const ExpressionTestBody& body) {
    try {
        std::map<std::string, double, std::less<>> inputs;
        for (const auto& input : body.get<"inputs">()) {
            const std::string alias(input.get<"alias">().view());
            const double value = input.get<"value">();
            const utils::Expression variable(alias);
            if (variable.variables().size() != 1 || variable.variables().front() != alias ||
                !std::isfinite(value) || !inputs.emplace(alias, value).second) {
                throw std::invalid_argument("变量名无效、重复或测试值不是有限数值");
            }
        }
        const auto compile = [&](std::string_view text) {
            utils::Expression expression(text);
            for (const auto& alias : expression.variables()) {
                if (!inputs.contains(alias)) {
                    throw std::invalid_argument("未提供变量测试值：" + alias);
                }
            }
            return expression;
        };
        const auto expression = compile(body.get<"expression">().view());
        std::vector<utils::Expression> conditions;
        for (const auto& rule : body.get<"unitRules">()) {
            conditions.push_back(compile(rule.get<"condition">().view()));
        }
        const auto resolve = [&](std::string_view alias) {
            return inputs.find(alias)->second;
        };
        const auto value = expression.evaluate(resolve);
        std::string unit(body.get<"unit">().view());
        std::int64_t matched{};
        for (std::size_t i = 0; i < conditions.size(); ++i) {
            if (conditions[i].evaluate(resolve) != 0) {
                unit = body.get<"unitRules">()[i].get<"unit">().view();
                matched = static_cast<std::int64_t>(i + 1);
                break;
            }
        }
        auto level = expression.requiredFunctionLevel();
        for (const auto& condition : conditions) {
            level = (std::max)(level, condition.requiredFunctionLevel());
        }
        ExpressionTestResult result;
        result.set<"value">(value).set<"unit">(unit).set<"matchedRule">(matched).set<"requiredFunctionLevel">(static_cast<std::int64_t>(level));
        return result;
    } catch (const std::invalid_argument& error) {
        common::fail(16004, error.what(), 400);
    } catch (const std::domain_error& error) {
        common::fail(16004, error.what(), 400);
    }
}

ExpressionValidateResult ProtocolService::validateExpression(const ExpressionValidateBody& body) {
    try {
        const utils::Expression expression(body.get<"expression">().view());
        const auto& variables = body.get<"variables">();
        for (const auto& alias : expression.variables()) {
            if (std::none_of(variables.begin(), variables.end(), [&](const auto& name) {
                    return name.view() == alias;
                })) {
                throw std::invalid_argument("未提供变量测试值：" + alias);
            }
        }
        ExpressionValidateResult result;
        result.set<"requiredFunctionLevel">(static_cast<std::int64_t>(expression.requiredFunctionLevel()));
        return result;
    } catch (const std::invalid_argument& error) {
        common::fail(16004, error.what(), 400);
    } catch (const std::domain_error& error) {
        common::fail(16004, error.what(), 400);
    }
}

MqttPreviewResult ProtocolService::previewMqtt(const MqttPreviewBody& body) {
    try {
        const auto& rawConfig = body.get<"config">();
        validateConfig("MQTT", rawConfig, true);
        (void)validateDerivedPoints(rawConfig);
        const auto reports = service::common::mqttReportConfigurations(rawConfig);
        const auto requestedTopic = body.get<"topic">().view();
        const auto& requestedCode = body.get<"deviceCode">();
        const auto selected = std::find_if(reports.begin(), reports.end(), [&](const std::string& wire) {
            const auto report = std::move(ruvia::json_value::parse(std::string_view(wire))).value();
            const auto topic = report.get<ruvia::string>("topic").take_value();
            return topic && service::common::mqttReportTopicMatches(topic->view(), requestedTopic, requestedCode ? requestedCode->view() : std::string_view{}, rawConfig.get<ruvia::string>("identityProperty").take_value()->view());
        });
        if (selected == reports.end()) {
            throw std::invalid_argument("示例 Topic 未匹配上报消息");
        }
        const auto decodedConfig = std::move(ruvia::parse_json<MqttConfig>(*selected)).value();

        const auto& config = decodedConfig;
        const auto topic = body.get<"topic">().view();
        if (topic.empty() || topic.find_first_of("+#") != std::string_view::npos || topic.find('\0') != std::string_view::npos) {
            throw std::invalid_argument("示例 Topic 须为不含通配符的具体 Topic");
        }
        const auto option = [](const auto& value, std::string_view fallback) {
            return value ? value->view() : fallback;
        };
        const auto layout = service::common::mqttReportLayout(config);
        const auto deviceCode = option(body.get<"deviceCode">(), "");
        auto payload = std::string(body.get<"payload">().view());
        if (layout.format == "binary") {
            std::string hex;
            for (const unsigned char ch : payload) {
                if (!std::isspace(ch)) {
                    hex += static_cast<char>(ch);
                }
            }
            if (hex.size() % 2) {
                throw std::invalid_argument("二进制示例须为完整的 HEX 字节");
            }
            payload.clear();
            for (std::size_t i = 0; i < hex.size(); i += 2) {
                unsigned value = 0;
                const auto parsed = std::from_chars(hex.data() + i, hex.data() + i + 2, value, 16);
                if (parsed.ec != std::errc{} || parsed.ptr != hex.data() + i + 2) {
                    throw std::invalid_argument("二进制示例 HEX 无效");
                }
                payload += static_cast<char>(value);
            }
        }
        if (payload.size() > 1048576) {
            throw std::invalid_argument("示例负载超过 1 MiB");
        }
        const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        const auto records = service::common::decodeMqttReport(layout, topic, payload, deviceCode, option(body.get<"timezone">(), service::message::device::kDefaultTimezone), now);
        MqttPreviewResult result;
        ruvia::array<MqttPreviewRecord> output;
        for (const auto& record : records) {
            MqttPreviewRecord row;
            ruvia::array<ruvia::string> errors;
            ruvia::array<MqttPreviewPoint> points;
            if (record.deviceCode.empty()) {
                errors.push_back(ruvia::string("未提取到设备编码"));
            } else if (!deviceCode.empty() && record.deviceCode != deviceCode) {
                errors.push_back(ruvia::string("设备编码与测试设备不匹配，实际接入将跳过此记录"));
            }
            if (!record.timeValid) {
                errors.push_back(ruvia::string("设备时间无效，实际接入将跳过此记录"));
            }
            for (std::size_t index = 0; index < layout.points.size(); ++index) {
                const auto& point = layout.points[index];
                const auto& value = record.values[index];
                if (!value) {
                    errors.push_back(ruvia::string(point.name + "：字段缺失或类型转换失败"));
                    continue;
                }
                MqttPreviewPoint preview;
                preview.set<"id">(point.id).set<"name">(point.name).set<"value">(utils::payloadScalarText(*value)).set<"unit">(point.unit);
                points.push_back(std::move(preview));
            }
            row.set<"deviceCode">(record.deviceCode).set<"time">(common::utcTimestampFromMilliseconds(record.occurredAtMs)).set<"points">(std::move(points)).set<"errors">(std::move(errors));
            output.push_back(std::move(row));
        }
        result.set<"records">(std::move(output));
        return result;
    } catch (const std::invalid_argument& error) {
        common::fail(16004, error.what(), 400);
    }
}

ruvia::task<void> ProtocolService::validateMqttDeviceProperties(ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config) {
    using Device = service::device::entities::DeviceEntity;
    auto builder = transaction.template repository<Device>().query_builder();
    builder.select({ { "parameters", ruvia::db_expr::column(Device::column_name<"protocol_params">()) } })
        .where(ruvia::db_expr::column(Device::column_name<"protocol_config_id">()) == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(Device::column_name<"deleted_at">()).is_null());
    const auto rows = co_await builder.get_raw_many();
    for (const auto& row : rows) {
        try {
            const auto parameters = std::move(ruvia::json_value::parse(row[0].template as<std::string_view>().value_or("{}"))).value();
            const auto values = parameters.get<ruvia::json_value>("parameters").take_value();
            if (!values) {
                throw std::invalid_argument("请填写设备标识固有属性");
            }
            validateMqttDeviceValues(config, *values);
        } catch (const std::invalid_argument& error) {
            service::common::fail(16004, "已有绑定设备的固有属性无效: " + std::string(error.what()), 400);
        }
    }
}

ruvia::task<void> ProtocolService::validateDeviceDerivedConfigurations(ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& replacement) {
    using Device = service::device::entities::DeviceEntity;
    using Source = service::device::entities::ExternalIoSourceEntity;
    using Model = entities::ProtocolConfigEntity;
    auto builder = transaction.template repository<Device>().query_builder("d");
    builder.select({ { "primary_id", Device::column<"protocol_config_id">().with_alias("d").to_expr().cast(ruvia::db_data_type::text) }, { "primary_config", Model::column<"config">().with_alias("p").to_expr() }, { "io_config", Model::column<"config">().with_alias("i").to_expr() }, { "derived", Source::column<"derived_config">().with_alias("s").to_expr() }, { "device", Device::column<"id">().with_alias("d").to_expr().cast(ruvia::db_data_type::text) }, { "node", Source::column<"node_id">().with_alias("s").to_expr().cast(ruvia::db_data_type::text) }, { "io_id", Source::column<"protocol_config_id">().with_alias("s").to_expr().cast(ruvia::db_data_type::text) } })
        .template join<Source>(ruvia::db_join_type::inner, "s", Source::column<"device_id">().with_alias("s").to_expr() == Device::column<"id">().with_alias("d").to_expr())
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">().with_alias("p").to_expr() == Device::column<"protocol_config_id">().with_alias("d").to_expr())
        .template join<Model>(ruvia::db_join_type::inner, "i", Model::column<"id">().with_alias("i").to_expr() == Source::column<"protocol_config_id">().with_alias("s").to_expr())
        .where((Device::column<"protocol_config_id">().with_alias("d").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid)) || (Source::column<"protocol_config_id">().with_alias("s").to_expr() == ruvia::db_expr::value(configId).cast(ruvia::db_data_type::uuid)))
        .and_where(Device::column<"deleted_at">().with_alias("d").to_expr().is_null());
    for (const auto& row : co_await builder.get_raw_many()) {
        const bool primary = row[0].template as<std::string_view>().value_or("") == configId;
        const auto combined = std::move(ruvia::json_value::parse(row[3].template as<std::string_view>().value_or("{}"))).value();
        const bool standalone = row[0].template as<std::string_view>() == row[6].template as<std::string_view>();
        std::vector<ruvia::json_value> sources;
        sources.push_back(std::move(ruvia::json_value::parse(primary ? replacement.view() : row[1].template as<std::string_view>().value_or("{}"))).value());
        if (!standalone) {
            sources.push_back(std::move(ruvia::json_value::parse(primary ? row[2].template as<std::string_view>().value_or("{}") : replacement.view())).value());
        }
        (void)validateDerivedPoints(combined, sources);
        if (!primary || standalone) {
            co_await requireExternalIoOutputs(transaction, row[5].template as<std::string_view>().value_or(""), row[4].template as<std::string_view>().value_or(""), configId, std::move(ruvia::parse_json<ExternalIoConfig>(replacement.view())).value());
        }
    }
}

ruvia::task<ruvia::db_rows> ProtocolService::edgeDerivedDevices(ruvia::db_transaction& transaction, std::string_view deviceId, std::string_view configId) {
    using Device = service::device::entities::DeviceEntity;
    using Source = service::device::entities::ExternalIoSourceEntity;
    using Link = service::link::entities::LinkEntity;
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using Model = entities::ProtocolConfigEntity;
    const auto text = [&](const ruvia::db_expr& value) {
        return ruvia::db_expr(value).cast(ruvia::db_data_type::text);
    };
    const auto uuid = [&](std::string_view value) {
        return ruvia::db_expr::value(value).cast(ruvia::db_data_type::uuid);
    };
    auto builder = transaction.template repository<Device>().query_builder("d");
    builder.select({ { "device", Device::column<"name">().with_alias("d").to_expr() }, { "node", ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(Node::column<"name">().with_alias("n").to_expr(), ruvia::db_expr::value("")), Node::column<"imei">().with_alias("n").to_expr() }) }, { "capability", Node::column<"capability">().with_alias("n").to_expr() }, { "primary_id", text(Device::column<"protocol_config_id">().with_alias("d").to_expr()) }, { "primary_config", Model::column<"config">().with_alias("p").to_expr() }, { "io_id", text(Source::column<"protocol_config_id">().with_alias("s").to_expr()) }, { "io_config", Model::column<"config">().with_alias("i").to_expr() }, { "derived", Source::column<"derived_config">().with_alias("s").to_expr() } })
        .template join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">().with_alias("l").to_expr() == Device::column<"link_id">().with_alias("d").to_expr())
        .template join<Node>(ruvia::db_join_type::inner, "n", Node::column<"id">().with_alias("n").to_expr() == Link::column<"edge_node_id">().with_alias("l").to_expr())
        .template join<Model>(ruvia::db_join_type::inner, "p", Model::column<"id">().with_alias("p").to_expr() == Device::column<"protocol_config_id">().with_alias("d").to_expr())
        .template join<Source>(ruvia::db_join_type::left, "s", Source::column<"device_id">().with_alias("s").to_expr() == Device::column<"id">().with_alias("d").to_expr())
        .template join<Model>(ruvia::db_join_type::left, "i", Model::column<"id">().with_alias("i").to_expr() == Source::column<"protocol_config_id">().with_alias("s").to_expr())
        .where(Device::column<"deleted_at">().with_alias("d").to_expr().is_null())
        .and_where(Link::column<"execution">().with_alias("l").to_expr() == "edge")
        .and_where(Link::column<"deleted_at">().with_alias("l").to_expr().is_null())
        .and_where(deviceId.empty() ? ((Device::column<"protocol_config_id">().with_alias("d").to_expr() == uuid(configId)) || (Source::column<"protocol_config_id">().with_alias("s").to_expr() == uuid(configId))) : (Device::column<"id">().with_alias("d").to_expr() == uuid(deviceId)));
    co_return co_await builder.get_raw_many();
}

std::optional<ProtocolService::EdgeDerivedGap> ProtocolService::edgeDerivedGap(const ruvia::db_row& row, const std::vector<service::common::DerivedPoint>& points) {
    const auto capability = std::move(ruvia::json_value::parse(row[2].template as<std::string_view>().value_or("{}"))).value();
    const auto level = service::common::derivedFunctionLevel(capability);
    const bool outputTypes = static_cast<bool>(capability.get<bool>("derivedOutputTypes").take_value().value_or(false));
    for (const auto& point : points) {
        if (const auto gap = service::common::derivedOutputGap(point, outputTypes)) {
            return EdgeDerivedGap{ level, "设备「" + row[0].template as<std::string>().value_or(std::string{}) + "」所在边缘节点「" + row[1].template as<std::string>().value_or(std::string{}) + "」" + *gap };
        }
        if (const auto gap = service::common::derivedFunctionGap(point, level)) {
            return EdgeDerivedGap{ level, "设备「" + row[0].template as<std::string>().value_or(std::string{}) + "」所在边缘节点「" + row[1].template as<std::string>().value_or(std::string{}) + "」" + *gap + "，请升级该节点固件" };
        }
    }
    return std::nullopt;
}

ruvia::task<void> ProtocolService::requireEdgeDerivedFunctions(ruvia::db_transaction& transaction, std::string_view configId, const ruvia::json_value& config) {
    const auto points = service::common::decodeDerivedPoints(config);
    if (points.empty()) {
        co_return;
    }
    const auto rows = co_await edgeDerivedDevices(transaction, {}, configId);
    for (const auto& row : rows) {
        if (const auto gap = edgeDerivedGap(row, points)) {
            if (gap->level == 0) {
                service::common::fail(16009, gap->message, 409);
            }
            service::common::fail(16004, gap->message, 400);
        }
    }
}

void ProtocolService::logPostUpdateFailure(std::string_view stage, std::string_view configId, std::string_view message) {
    LOG_WARN << "protocol post-update " << stage << " failed: config=" << configId
             << " error=" << message;
}

std::string ProtocolService::itemJson(const ruvia::db_row& row) {
    const auto enabled = row[3].as<bool>().value_or(false);
    std::string result = "{\"id\":" + service::utils::jsonQuoted(row[0].template as<std::string_view>().value_or("")) +
        ",\"protocol\":" +
        service::utils::jsonQuoted(row[1].template as<std::string_view>().value_or("")) +
        ",\"name\":" + service::utils::jsonQuoted(row[2].template as<std::string_view>().value_or("")) +
        ",\"enabled\":" + (enabled ? "true" : "false") +
        ",\"config\":" + (row[1].template as<std::string_view>().value_or("") == "ExternalIO" ? externalIoConfigJson(row[4].template as<std::string_view>().value_or("{}")) : std::string(row[4].template as<std::string_view>().value_or("{}"))) +
        ",\"remark\":" + service::utils::jsonQuoted(row[5].template as<std::string_view>().value_or("")) +
        ",\"created_at\":" +
        service::utils::jsonQuoted(row[6].template as<std::string_view>().value_or("")) +
        ",\"updated_at\":" +
        service::utils::jsonQuoted(row[7].template as<std::string_view>().value_or("")) + "}";
    return result;
}

} // namespace service::protocol
