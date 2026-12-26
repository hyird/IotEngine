#include <initializer_list>
#include <iostream>
#include <utility>

#include "service/common/http/http.h"
#include "service/features/collector/mqtt/mqtt.protocol.h"
#include "service/features/derived/derived.protocol.h"
#include "service/modules/protocol/mqtt/mqtt.service.h"
#include "service/modules/protocol/mqtt/preview.service.h"

namespace {
void require(bool value, const char* reason) {
    if (!value) {
        throw std::runtime_error(reason);
    }
}

constexpr std::string_view kPoint = "00000000-0000-7000-8000-000000000001";

using service::protocol::MqttCommandMessage;
using service::protocol::MqttConfig;

service::common::Result<service::protocol::MqttPreviewResult> tryPreview(ruvia::json_value config, std::string_view topic, std::string_view payload, std::string_view code = "") {
    service::protocol::MqttPreviewBody body;
    body.set<"config">(std::move(config)).set<"topic">(topic).set<"payload">(payload).set<"deviceCode">(code).set<"timezone">("+08:00");
    return service::protocol::MqttPreviewService::previewMqtt(service::collector::mqtt::reportPort(), service::derived::pointPort(), body);
}

service::common::Result<service::protocol::MqttPreviewResult> tryPreview(const MqttConfig& config, std::string_view topic, std::string_view payload, std::string_view code = "") {
    return tryPreview(ruvia::json_value(config), topic, payload, code);
}

service::protocol::MqttPreviewResult preview(ruvia::json_value config, std::string_view topic, std::string_view payload, std::string_view code = "") {
    auto result = tryPreview(std::move(config), topic, payload, code);
    if (!result) {
        throw std::runtime_error("unexpected preview failure: " + result.error().message);
    }
    return std::move(*result);
}

service::protocol::MqttPreviewResult preview(const MqttConfig& config, std::string_view topic, std::string_view payload, std::string_view code = "") {
    return preview(ruvia::json_value(config), topic, payload, code);
}

MqttConfig configuration(std::string_view field = "temperature", std::string_view type = "DOUBLE") {
    auto config = ruvia::parse_json<MqttConfig>(R"({
        "identityProperty":"serial","parameters":[{"name":"serial","dataType":"STRING"},{"name":"uuid","dataType":"STRING"},{"name":"route","dataType":"STRING"}],
        "storagePolicy":"report","topic":"devices","qos":1
    })")
                      .value();
    config.ensure<"points">().emplace_back().set<"id">(kPoint).set<"name">("温度").set<"field">(field).set<"dataType">(type);
    return config;
}

void testFormatsAndTime() {
    auto json = configuration();
    json.set<"recordsPath">("/devices").set<"identitySource">("payload").set<"deviceCodeField">("/code").set<"timeField">("/time").set<"timeFormat">("iso8601");
    const auto result = preview(json, "devices", R"({"devices":[{"code":"D001","temperature":256,"time":"2026-01-01T08:00:00.123"},{"code":"D002","temperature":"bad"}]})");
    require(result.get<"records">().size() == 2, "nested records lost");
    const auto& record = result.get<"records">()[0];
    require(record.get<"deviceCode">().view() == "D001" && record.get<"time">().view() == "2026-01-01T00:00:00Z", "identity or timezone incorrect");
    require(std::abs(std::stod(std::string(record.get<"points">()[0].get<"value">().view())) - 256.0) < 0.00001, "native MQTT value must remain unscaled");
    require(result.get<"records">()[1].get<"errors">().size() == 1, "missing point diagnostic");
    auto text = configuration("1");
    text.set<"payloadFormat">("text").set<"identitySource">("payload").set<"deviceCodeField">("0").set<"delimiter">(",").set<"recordDelimiter">(";");
    const auto rows = preview(text, "devices", "D001,12.5;D002,18");
    require(rows.get<"records">().size() == 2 && rows.get<"records">()[1].get<"points">()[0].get<"value">().view() == "18", "text records or conversion failed");
    auto binary = configuration("4:2:UINT:LE");
    binary.set<"payloadFormat">("binary").set<"identitySource">("payload").set<"deviceCodeField">("0:4:UTF8").set<"recordLength">(6);
    const auto bytes = preview(binary, "devices", "44 30 30 31 00 01 44 30 30 32 10 00");
    require(bytes.get<"records">().size() == 2 && bytes.get<"records">()[0].get<"points">()[0].get<"value">().view() == "256", "binary batch or byte order failed");
    const auto mixedHex = preview(binary, "devices", "44\t303031\naB 00");
    require(mixedHex.get<"records">().front().get<"points">().front().get<"value">().view() == "171", "preview lost mixed-case HEX or whitespace support");
    for (const auto bad : { "44 303031 0", "44 303031 0g 00" }) {
        const auto badResult = tryPreview(binary, "devices", bad);
        require(!badResult, "invalid HEX sample accepted");
        require(badResult.error().code == 16004 && badResult.error().message.find("HEX") != std::string::npos, "HEX sample lost its validation error");
    }
    auto enums = configuration("temperature", "BOOL");
    auto& mappings = enums.ensure<"points">().front().ensure<"enumValues">();
    mappings.emplace_back().set<"input">("on").set<"output">("true");
    mappings.emplace_back().set<"input">("off").set<"output">("false");
    const auto enumResult = preview(enums, "devices", R"({"temperature":"on"})", "D001");
    require(enumResult.get<"records">()[0].get<"points">()[0].get<"value">().view() == "true", "enum conversion failed");
    auto topic = configuration();
    topic.set<"identitySource">("topic").set<"topicDeviceSegment">(1).set<"topic">("devices/+/telemetry");
    const auto topicResult = preview(topic, "devices/D002/telemetry", R"({"temperature":8})");
    require(topicResult.get<"records">()[0].get<"deviceCode">().view() == "D002", "topic identity failed");
}

void testRecordLimitAndPointers() {
    auto config = configuration("/a~1b/0/~0reading", "STRING");
    config.set<"recordsPath">("/~0device~1batch");
    ruvia::model_map<ruvia::model_array<ruvia::json_value>> message;
    auto& records = message.insert_or_assign("~device/batch");
    for (unsigned i = 0; i < 256; ++i) {
        records.push_back(ruvia::json_value::parse(R"({"a/b":[{"~reading":"line\nbreak"}]})").value());
    }
    const auto result = preview(config, "devices", ruvia::to_json(message), "D001");
    const auto& rows = result.get<"records">();
    require(rows.size() == 256 && rows.back().get<"points">().front().get<"value">().view() == "line\nbreak", "escaped record or field pointer failed at batch limit");
    records.push_back(ruvia::json_value::parse("{}").value());
    const auto oversized = tryPreview(config, "devices", ruvia::to_json(message), "D001");
    require(!oversized, "oversized JSON batch was partially accepted");
    require(oversized.error().message == "单条消息最多 256 条设备记录", "oversized JSON batch lost its diagnostic");
}

void testDataTimeSelection() {
    const auto timeConfig = [](std::string_view source, std::string_view field = {}, std::string_view report = {}) {
        auto result = configuration();
        result.set<"timeSource">(source);
        if (!field.empty()) {
            result.set<"timeField">(field);
        }
        if (!report.empty()) {
            result.set<"reportTemplate">(report);
        }
        return result;
    };
    constexpr std::string_view templ = R"({"temperature":"$point:温度","a/b":{"~clock":["$time"]}})";
    auto timed = timeConfig("payload", "", templ);
    timed.set<"timeFormat">("unix_s");
    const auto result = preview(timed, "devices", R"({"temperature":8,"a/b":{"~clock":[1767225600]}})", "D001");
    require(result.get<"records">().front().get<"time">().view() == "2026-01-01T00:00:00Z", "$time path was not derived for preview");
    const auto bare = timeConfig("payload", "clock", R"({"temperature":"$point:温度","clock":"$time"})");
    (void)preview(bare, "devices", R"({"temperature":8,"clock":1767225600000})", "D001");
    for (const auto& invalid : {
             timeConfig("payload", "clock"),
             timeConfig("received", "clock"),
             timeConfig("received", "", templ),
             timeConfig("payload", "wrong", templ),
             timeConfig("payload", "", R"({"temperature":"$point:温度"})"),
             timeConfig("invalid") }) {
        bool rejected = false;
        try {
            (void)preview(invalid, "devices", R"({"temperature":8})", "D001");
        } catch (const std::exception&) {
            rejected = true;
        }
        require(rejected, "inconsistent data time selection was accepted");
    }
}

void testRejectedConfiguration() {
    auto identity = configuration();
    identity.set<"identitySource">("payload");
    auto binary = configuration("0:8:UINT");
    binary.set<"payloadFormat">("binary");
    auto text = configuration("-1");
    text.set<"payloadFormat">("text");
    auto enums = configuration();
    auto& mappings = enums.ensure<"points">().front().ensure<"enumValues">();
    mappings.emplace_back().set<"input">("a").set<"output">("1");
    mappings.emplace_back().set<"input">("b").set<"output">("1.0");
    // scale 不是模型字段，保留原始输入以检测废弃配置是否仍被拒绝。
    auto scale = ruvia::json_value::parse(R"({
        "identityProperty":"serial","parameters":[{"name":"serial","dataType":"STRING"},{"name":"uuid","dataType":"STRING"},{"name":"route","dataType":"STRING"}],
        "storagePolicy":"report","topic":"devices","qos":1,"commandTopic":"commands",
        "points":[{"id":"00000000-0000-7000-8000-000000000001","name":"温度","field":"temperature","dataType":"DOUBLE","writable":true,"scale":0}]
    })")
                     .value();
    for (const auto& config : { ruvia::json_value(identity), ruvia::json_value(binary), ruvia::json_value(text), std::move(scale), ruvia::json_value(enums) }) {
        bool rejected = false;
        try {
            (void)preview(config.clone(), "devices", "{}");
        } catch (const std::exception&) {
            rejected = true;
        }
        require(rejected, "invalid configuration accepted");
    }
    bool rejected = false;
    try {
        (void)preview(configuration(), "different", "{}");
    } catch (const std::exception&) {
        rejected = true;
    }
    require(rejected, "unmatched sample topic accepted");
    auto wildcard = configuration();
    wildcard.set<"identitySource">("topic").set<"topicDeviceSegment">(1).set<"topic">("devices/+");
    rejected = false;
    try {
        (void)preview(wildcard, "devices/+", R"({"temperature":1})");
    } catch (const std::exception&) {
        rejected = true;
    }
    require(rejected, "wildcard sample topic accepted as a concrete publication topic");

    auto tree = configuration();
    tree.set<"identitySource">("payload").set<"deviceCodeField">("serial").set<"topic">("devices/#");
    const auto parent = preview(tree, "devices", R"({"serial":"D001","temperature":1})");
    require(parent.get<"records">().front().get<"deviceCode">().view() == "D001", "trailing # must also match the parent topic");
    tree.set<"topic">("#");
    rejected = false;
    try {
        (void)preview(tree, "$SYS/metrics", R"({"serial":"D001","temperature":1})");
    } catch (const std::exception&) {
        rejected = true;
    }
    require(rejected, "a root wildcard must not match system topics");
}

void testTemplates() {
    const auto withTemplate = [](std::string_view value, bool writable = true) {
        auto config = configuration();
        config.set<"commandTopic">("commands").set<"commandTemplate">(value);
        config.ensure<"points">().front().set<"writable">(writable);
        return config;
    };
    const auto withReport = [](std::string_view value) {
        auto config = configuration();
        config.set<"reportTemplate">(value);
        return config;
    };
    const auto valid = withTemplate(R"({"device":"$param:serial","set":{"target":"$point:温度"},"again":"$point:温度","constant":false,"$point:温度":"key remains literal"})");
    const auto namedResult = preview(valid, "devices", R"({"temperature":8})", "D001");
    require(namedResult.get<"records">()[0].get<"points">()[0].get<"value">().view() == "8", "named template altered report value");
    const auto legacyResult = preview(withTemplate(R"({"values":{"temperature":"$point:温度"}})"), "devices", R"({"temperature":8})", "D001");
    require(legacyResult.get<"records">()[0].get<"points">()[0].get<"value">().view() == "8", "legacy values template altered report value");

    const std::string report = " {\"code\":\"$param:serial\",\"temperature\":\"$point:温度\",\"at\":0,\"constant\":42} ";
    const auto metadata = withReport(report);
    const ruvia::json_value metadataToken(metadata);
    auto parsedMetadata = ruvia::from_json<service::protocol::MqttConfig>(metadataToken);
    require(parsedMetadata.has_value(), "MQTT metadata fixture must parse");
    const auto typed = std::move(parsedMetadata).value();
    require(typed.get<"reportTemplate">() && typed.get<"reportTemplate">()->view() == report, "report template metadata was dropped or normalized");
    const auto serializedText = ruvia::to_json(typed);
    const auto serialized = ruvia::json_value_view::parse(serializedText).value();
    const auto storedReport = serialized.get<std::string>("reportTemplate").take_value();
    require(storedReport == report, "preview serialization lost report template");
    const auto metadataResult = preview(metadata, "devices", R"({"temperature":8})", "D001");
    require(metadataResult.get<"records">()[0].get<"points">()[0].get<"value">().view() == "8", "report metadata altered canonical preview");

    ruvia::model_map<ruvia::json_value> nested;
    auto value = ruvia::json_value::from("$point:温度");
    for (int i = 0; i < 33; ++i) {
        nested.insert_or_assign("nested", std::move(value));
        value = ruvia::json_value::from(nested);
    }
    ruvia::model_map<ruvia::model_string> oversized;
    oversized.insert_or_assign("constant", std::string(16384, 'x'));
    auto duplicateName = configuration();
    duplicateName.ensure<"points">().emplace_back().set<"id">("00000000-0000-7000-8000-000000000002").set<"name">("温度").set<"field">("other").set<"dataType">("DOUBLE");
    for (const auto& config : {
             withTemplate(R"({"target":"$point:不存在"})"),
             withTemplate(R"({"target":"$unknown"})"),
             withTemplate(R"({"target":"$time"})"),
             withTemplate(R"({"target":"$point:"})"),
             withTemplate(R"({"target":"$point:温度"})", false),
             withTemplate(R"({"target":1,"target":"$point:温度"})"),
             withTemplate(R"(["$point:温度"])"),
             withTemplate(value.view()),
             withTemplate(ruvia::to_json(oversized)),
             withReport(R"({"a":"$point:温度","b":"$point:温度"})"),
             withReport(R"({"a":"$values"})"),
             withReport(R"({"a":"$point:不存在"})"),
             withReport(R"({"a":"$point:温度","b":"$param:serial","c":"$param:serial"})"),
             withReport(R"({"a":"$point:温度","b":"$time","c":"$time"})"),
             withReport(value.view()),
             withReport("[]"),
             std::move(duplicateName) }) {
        bool rejected = false;
        try {
            (void)preview(config, "devices", R"({"temperature":8})", "D001");
        } catch (const std::exception&) {
            rejected = true;
        }
        require(rejected, "invalid template accepted by module");
    }
}

void testMultipleControlMessages() {
    const auto command = [](std::string_view id, std::string_view name, std::string_view topic, std::string_view payload, std::initializer_list<std::string_view> required) {
        MqttCommandMessage message;
        message.set<"id">(id).set<"name">(name).set<"topic">(topic).set<"templateText">(payload);
        auto& ids = message.ensure<"requiredPointIds">();
        for (const auto point : required) {
            ids.emplace_back(point);
        }
        return message;
    };
    const auto withCommands = [](const MqttCommandMessage& message, const MqttCommandMessage* other = nullptr) {
        auto config = configuration();
        config.ensure<"points">().front().set<"writable">(true);
        auto& commands = config.ensure<"commands">();
        commands.push_back(message);
        if (other) {
            commands.push_back(*other);
        }
        return config;
    };
    constexpr std::string_view firstId = "00000000-0000-7000-8000-000000000010";
    constexpr std::string_view secondId = "00000000-0000-7000-8000-000000000011";
    const auto first = command(firstId, "设置温度", "commands/{param:serial}", R"({"set":"$point:温度"})", { kPoint });
    const auto second = command(secondId, "温度校准", "calibrate/{param:serial}", R"({"calibrate":"$point:温度"})", {});
    const auto valid = withCommands(first, &second);
    const ruvia::json_value configToken(valid);
    auto parsedConfig = ruvia::from_json<service::protocol::MqttConfig>(configToken);
    require(parsedConfig.has_value(), "MQTT commands fixture must parse");
    const auto parsed = std::move(parsedConfig).value();
    require(parsed.get<"commands">() && parsed.get<"commands">()->size() == 2, "multiple command configuration lost");
    const auto encoded = ruvia::to_json(parsed);
    require(encoded.find("requiredPointIds") != std::string::npos && encoded.find("templateText") == std::string::npos, "command wire field names changed");
    const auto previewed = preview(valid, "devices", R"({"temperature":8})", "D001");
    require(previewed.get<"records">()[0].get<"points">().size() == 1, "multiple commands changed reports");
    auto onlyControl = withCommands(first);
    onlyControl.set<"reportTemplate">("{}");
    onlyControl.ensure<"points">().front().set<"field">("");
    const auto report = preview(onlyControl, "devices", "{}", "D001");
    require(report.get<"records">()[0].get<"points">().empty() && report.get<"records">()[0].get<"errors">().empty(), "control-only attribute was parsed as a report field");
    const auto topic = command(firstId, "Topic", "commands/{point:温度}", "{}", { kPoint });
    (void)preview(withCommands(topic), "devices", "{}", "D001");
    const auto duplicate = command(secondId, "设置温度", "commands", R"({"set":"$point:温度"})", {});
    for (const auto& config : {
             withCommands(first, &first),
             withCommands(first, &duplicate),
             withCommands(command(firstId, "设置", "commands", R"({"set":"$point:温度"})", { "missing" })),
             withCommands(command(firstId, "设置", "commands", R"({"set":"$point:温度"})", { kPoint, kPoint })),
             withCommands(command(firstId, "设置", "commands/+", R"({"set":"$point:温度"})", { kPoint })),
             withCommands(command(firstId, "设置", "commands", R"({"set":"$point:不存在"})", {})),
             withCommands(command(firstId, "设置", "commands", R"({"set":["$point:温度"]})", {})),
             withCommands(command(firstId, "设置", "commands/{point:温度}", "{}", {})),
             withCommands(command(firstId, "设置", "commands/prefix{param:serial}", R"({"set":"$point:温度"})", { kPoint })),
             withCommands(command(firstId, "设置", "commands", R"({"set":"$values"})", { kPoint })) }) {
        bool rejected = false;
        try {
            (void)preview(config, "devices", "{}", "D001");
        } catch (const std::exception&) {
            rejected = true;
        }
        require(rejected, "invalid control message accepted");
    }
}

void testTemplateValueSemantics() {
    using Template = service::utils::JsonValueTemplate;
    const auto compile = [] {
        const std::string input = R"({"z":{"items":[{"target":"$point:温度","optional":"$optional"},[true,null,{}]]},"a":[],"escaped\"key":"$param:serial"})";
        return Template(input, { "$point:温度", "$optional", "$param:serial" }, { "$optional" });
    };
    Template::Values values;
    values.emplace("$point:温度", ruvia::json_value::from(12.5));
    values.emplace("$param:serial", ruvia::json_value::from("D001"));
    constexpr std::string_view expected = R"({"z":{"items":[{"target":12.5},[true,null,{}]]},"a":[],"escaped\"key":"D001"})";
    const auto verify = [&](const Template& value) {
        require(value.render(values) == expected, "template ownership, member order, or nested rendering changed");
        require(value.references() == Template::Tokens({ "$point:温度", "$optional", "$param:serial" }), "template references lost after copy or move");
    };

    auto original = compile();
    verify(original);
    auto copied = original;
    verify(copied);
    auto moved = std::move(original);
    verify(moved);
    original = copied;
    verify(original);
    original = std::move(moved);
    verify(original);
    verify(copied);

    const Template lexical(R"({"n":1.20e+3,"s":"\u0061","param":"$param:serial","other":"$param:serial"})", { "$param:serial" });
    values.at("$param:serial") = ruvia::json_value::parse(R"([null,1.0,"\u005C"])").value();
    require(lexical.render(values) == R"({"n":1.20e+3,"s":"\u0061","param":[null,1.0,"\u005C"],"other":[null,1.0,"\u005C"]})", "template changed raw literals or consumed a reused JSON parameter");
}

void testCommandResponseConfiguration() {
    const auto make = [](std::string_view fields, std::string_view topic = "devices/{param:serial}/result", int timeout = 10000) {
        auto config = configuration();
        config.ensure<"points">().front().set<"writable">(true);
        auto& command = config.ensure<"commands">().emplace_back();
        command.set<"id">("00000000-0000-7000-8000-000000000010").set<"name">("设置").set<"topic">("devices/{param:serial}/down").set<"templateText">(R"({"id":"$point:温度","route":"$param:route","uuid":"$param:uuid","value":"$point:温度"})");
        command.ensure<"requiredPointIds">().emplace_back(kPoint);
        command.ensure<"response">().set<"topic">(topic).set<"matchFields">(ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(fields).value()).set<"codeField">("/code").set<"successCode">(0).set<"timeoutMs">(timeout);
        return config;
    };
    const auto valid = make(R"(["/id","/route"])");
    (void)preview(valid, "devices", R"({"temperature":8})", "D001");
    const ruvia::json_value configToken(valid);
    auto parsedConfig = ruvia::from_json<service::protocol::MqttConfig>(configToken);
    require(parsedConfig.has_value(), "MQTT command response fixture must parse");
    const auto parsed = std::move(parsedConfig).value();
    require(parsed.get<"commands">()->front().get<"response">().has_value(), "generic result configuration lost");
    for (const auto& invalid : { make(R"(["/route"])"), make(R"(["/id","/unknown"])"), make(R"(["/id","/id"])"), make(R"(["/id"])", "devices/+/result"), make(R"(["/id"])", "devices/{param:serial}/result", 0) }) {
        bool rejected = false;
        try {
            (void)preview(invalid, "devices", "{}", "D001");
        } catch (const std::exception&) {
            rejected = true;
        }
        require(rejected, "invalid result correlation accepted");
    }
}

void testDevicePropertyBinding() {
    const auto mqtt = service::collector::mqtt::reportPort();
    auto properties = configuration();
    properties.set<"qos">(0).set<"commandTopic">("commands/{param:route}");
    properties.ensure<"points">().front().set<"writable">(true);
    const ruvia::json_value config(properties);
    const auto check = [&](std::string_view values) {
        try {
            service::protocol::ProtocolMqttService::validateMqttDeviceValues(mqtt, config, ruvia::json_value::parse(values).value());
            return std::string{};
        } catch (const std::invalid_argument& error) {
            return std::string(error.what());
        }
    };
    require(check(R"({"serial":"A","route":"west"})").empty(), "valid device command binding rejected");
    require(check(R"({"serial":"","route":"west"})") == "设备标识固有属性不能为空: serial", "empty MQTT device identifier accepted");
    require(check(R"({"serial":"A","route":false})") == "固有属性类型不匹配: route", "device property type mismatch accepted");
    require(check(R"({"serial":"A","route":"a/b"})") == "Topic 固有属性值无效: route", "MQTT property escaped a topic level");
    require(check(R"({"serial":"A","route":null})") == "Topic 固有属性缺失或不是标量: route", "topic binding accepted null");
}

void testMultipleReports() {
    const auto report = [](std::string_view id, std::string_view name, std::string_view topic, std::string_view field) {
        service::common::MqttReport result;
        result.set<"id">(id).set<"name">(name).set<"topic">(topic).set<"qos">(1).set<"reportTemplate">(R"({"value":"$point:温度"})");
        result.ensure<"pointFields">().emplace_back().set<"pointId">(kPoint).set<"field">(field);
        return result;
    };
    const auto withReports = [](const auto&... reports) {
        auto base = configuration();
        base.set<"timeSource">("payload").set<"timeField">("ignored-root-clock");
        const ruvia::json_value root(base);
        auto fields = root.get<ruvia::model_map<ruvia::json_value>>().value();
        ruvia::model_array<service::common::MqttReport> messages;
        (messages.push_back(reports), ...);
        fields.insert_or_assign("reports", ruvia::json_value::from(messages));
        return ruvia::json_value::from(fields);
    };
    const auto first = report("00000000-0000-4000-8000-000000000002", "温度", "devices/{param:serial}/temperature", "/value");
    const auto second = report("00000000-0000-4000-8000-000000000003", "另一映射", "devices/{param:serial}/alternate", "/value");
    const ruvia::json_value legacy(configuration());
    for (const auto invalid : { "null", R"("legacy")", "{}" }) {
        auto fields = legacy.get<ruvia::model_map<ruvia::json_value>>().value();
        fields.insert_or_assign("reports", ruvia::json_value::parse(invalid).value());
        const auto res = tryPreview(ruvia::json_value::from(fields), "devices", R"({"temperature":2})", "D001");
        require(!res, "invalid reports fell back to the legacy topic");
        require(res.error().code == 16004, "invalid list lost MQTT validation code");
    }
    auto config = withReports(first, second);
    const auto value = preview(std::move(config), "devices/D001/alternate", R"({"value":42})", "D001");
    require(value.get<"records">().size() == 1 && value.get<"records">()[0].get<"points">()[0].get<"value">().view() == "42", "preview did not select second report");
    auto unknown = report("00000000-0000-4000-8000-000000000004", "未知点位", "devices/{param:serial}/other", "/value");
    unknown.ensure<"pointFields">().front().set<"pointId">("00000000-0000-7000-8000-000000000099");
    const auto unknownResult = tryPreview(withReports(first, unknown), "devices/D001/temperature", "{}", "D001");
    require(!unknownResult, "an unmatched message with an unknown binding was accepted");
    require(unknownResult.error().code == 16004 && unknownResult.error().message == "上报消息引用了未知或重复属性", "binding error must retain the protocol rejection");
    const auto invalidSelector = report("00000000-0000-4000-8000-000000000003", "无效路径", "devices/{param:serial}/other", "/~2");
    for (const auto& bad : { withReports(), withReports(first, first), withReports(first, invalidSelector), withReports(first, report("00000000-0000-4000-8000-000000000003", "重叠", "devices/+/temperature", "/value")) }) {
        const auto badResult = tryPreview(bad.clone(), "devices/D001/temperature", "{}", "D001");
        require(!badResult, "invalid report list or overlapping topics accepted");
    }
}
} // namespace

int main() {
    try {
        testDevicePropertyBinding();
        testMultipleReports();
        testFormatsAndTime();
        testRecordLimitAndPointers();
        testDataTimeSelection();
        testRejectedConfiguration();
        testTemplates();
        testMultipleControlMessages();
        testTemplateValueSemantics();
        testCommandResponseConfiguration();
        std::cout << "MQTT configuration tests passed\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
