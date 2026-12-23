#include <cstdint>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/telemetry/latest.message.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/types/uuid.h"
#include "service/features/ingest/telemetry.protocol.h"
#include "service/infra/worker/uuid_v7.h"

void require(bool value, const char* message) {
    if (!value) {
        throw std::runtime_error(message);
    }
}

void testLatestPoints() {
    namespace telemetry = service::message::telemetry;
    const auto point = [](std::string_view raw, std::string_view type) {
        telemetry::LatestPoint result;
        result.configuredType = type;
        auto reading = std::make_shared<telemetry::LiveReading>();
        reading->value = ruvia::json_value::parse(raw).value();
        result.reading = std::move(reading);
        return result;
    };
    const auto flag = point("false", "BOOL");
    const auto flow = point("18446744073709551615", "UINT64");
    const auto flagText = telemetry::latestPointText(flag);
    const auto flowText = telemetry::latestPointText(flow);
    require(flagText.view() == "0" && flowText.view() == "18446744073709551615", "device display changed numeric precision or BOOL");
    const auto flagValue = telemetry::latestPointValue(flag);
    const auto flowValue = telemetry::latestPointValue(flow);
    require(flagValue.view() == "0" && flowValue.view() == "18446744073709551615", "open access coerced numeric values into strings");
    const auto code = point(R"("0001")", "STRING");
    const auto json = point(R"([1,true,{"n":42}])", "JSON");
    const auto codeValue = telemetry::latestPointValue(code);
    const auto jsonValue = telemetry::latestPointValue(json);
    require(codeValue.view() == R"("0001")" && jsonValue.view() == R"([1,true,{"n":42}])", "native text or compound point was converted");
    const telemetry::LatestPoint missing;
    const auto cleared = point("null", "BOOL");
    const auto absentText = telemetry::latestPointText(missing);
    const auto clearedText = telemetry::latestPointText(cleared);
    require(absentText.view() == "-" && clearedText.view() == "-" && telemetry::latestPointValue(missing).is_null() && telemetry::latestPointValue(cleared).is_null(), "missing points must display '-' but produce JSON null externally");
}

int main() {
    service::common::UuidV7State uuidState;
    try {
        testLatestPoints();
        service::message::ParsedDeviceMessage input;
        input.acquisitionId = service::infra::nextUuidV7(uuidState);
        input.observedAtMs = 123;
        input.occurredAtMs = 456;
        input.valuesJson = R"({"values":{"n":{"value":12.5,"unit":"C"},"b":{"value":true},"s":{"value":"0012"},"nil":{"value":null},"text":{"value":"\"type\":\"JPEG\""}}})";
        service::telemetry::contract::normalize(input);
        const auto decoded = ruvia::json_value::parse(input.valuesJson).value();
        require(decoded.is_object(), "normalized telemetry is invalid JSON");
        require(input.eventKind == "sample", "text accidentally classified as media");
        require(input.valuesJson.find("\"model\":null") != std::string::npos, "absent model provenance was fabricated");
        require(input.valuesJson.find("\"value_type\":\"number\"") != std::string::npos, "numeric type lost");
        require(input.valuesJson.find("\"value_type\":\"boolean\"") != std::string::npos, "boolean type lost");
        require(input.valuesJson.find("\"value\":\"0012\"") != std::string::npos, "string precision changed");
        require(input.valuesJson.find("\"quality\":\"missing\"") != std::string::npos, "null quality not represented");
        require(input.valuesJson.find("\"sample_time_ms\":123") != std::string::npos, "sample time changed");
        require(input.valuesJson.find("\"received_time_ms\":456") != std::string::npos, "receipt time changed");
        const auto once = input.valuesJson;
        service::telemetry::contract::normalize(input);
        require(input.valuesJson == once, "normalization is not idempotent");
        {
            auto extended = input;
            extended.rawPacketIds = { "quoted\"id", "line\nbreak" };
            extended.valuesJson = R"({"extra":{"raw":1.2300e+20},"values":{"old":{"type":"JPEG","value":"INVALID_JPEG"}},"values":{"a\"b":{"type":"JPEG","value":"INVALID_JPEG"},"a\"b":{"derived":true,"value":null,"value":18446744073709551615,"sample_time_ms":-2,"quality":"stale","custom":[false,null]}}})";
            service::telemetry::contract::normalize(extended);
            const auto normalized = ruvia::json_value::parse(extended.valuesJson).value();
            const auto points = normalized.get<ruvia::json_value>("values").take_value().value();
            const auto point = points.get<ruvia::json_value>("a\"b").take_value().value();
            const auto number = point.get<ruvia::json_value>("value").take_value().value();
            const auto extra = normalized.get<ruvia::json_value>("extra").take_value().value();
            const auto custom = point.get<ruvia::json_value>("custom").take_value().value();
            const auto ids = normalized.get<ruvia::model_array<ruvia::model_string>>("raw_packet_ids").take_value().value();
            require(extended.eventKind == "sample" && !points.get<ruvia::json_value>("old").take_value(), "superseded duplicate point affected history");
            require(number.view() == "18446744073709551615" && extra.view() == R"({"raw":1.2300e+20})" && custom.view() == "[false,null]", "dynamic JSON changed type or precision");
            const auto quality = point.get<ruvia::model_string>("quality").take_value();
            require(point.get<std::int64_t>("sample_time_ms").take_value() == -2 && quality && quality->view() == "stale", "derived metadata was overwritten");
            require(ids.size() == 2 && ids[0].view() == extended.rawPacketIds[0] && ids[1].view() == extended.rawPacketIds[1], "packet IDs were reordered or double escaped");
        }
        {
            const std::vector<std::vector<std::uint8_t>> frames{ {}, { 0xab, 0x00 }, { 0x01 } };
            require(service::message::rawPayloadsFromJson(service::message::rawPayloadsJson(frames)) == frames, "HEX payload order or empty frame changed");
            require(service::message::rawPayloadsFromJson(R"(["01","FF",])").empty(), "trailing comma in HEX payload accepted");
            require(service::message::rawPayloadsFromJson(R"(["01","AB","0G"])").empty(), "invalid HEX payload silently truncated");
        }
        input.modelId = "00000000-0000-7000-8000-000000000002";
        input.valuesJson = R"({"values":{"image":{"type":"JPEG","value":"INVALID_JPEG"}}})";
        service::telemetry::contract::normalize(input);
        require(input.eventKind == "image", "JPEG was not classified as media");
        require(input.valuesJson.find("\"quality\":\"invalid\"") != std::string::npos, "invalid media quality lost");
        require(input.valuesJson.find("\"revision\"") == std::string::npos, "removed model revision was emitted");
        {
            auto edge = input;
            edge.protocol = "SL651";
            edge.valuesJson = R"({"function_code":"36","values":{"image":{"dataType":"JPEG","value":"INVALID_JPEG"},"binary":{"dataType":"HEX","value":"0001"}}})";
            service::telemetry::contract::normalize(edge);
            const auto report = ruvia::parse_json<service::message::PointReport>(edge.valuesJson).value();
            const auto image = report.get<"values">().get<ruvia::json_object>("image").take_value().value();
            const auto binary = report.get<"values">().get<ruvia::json_object>("binary").take_value().value();
            const auto matches = [](const ruvia::json_object& point, std::string_view field, std::string_view expected) {
                const auto value = point.get<ruvia::model_string>(field).take_value();
                return value && value->view() == expected;
            };
            require(edge.eventKind == "image" && matches(image, "type", "JPEG") && matches(image, "value_type", "media") && matches(image, "quality", "invalid"), "Edge SL651 image bypassed media delivery or history filtering");
            require(matches(binary, "value_type", "string") && matches(binary, "value", "0001"), "Edge SL651 HEX value was misclassified as an image");
        }
        input.valuesJson = R"({"values":{"bad":{"unit":"C"}}})";
        bool rejected = false;
        try {
            service::telemetry::contract::normalize(input);
        } catch (const std::runtime_error&) {
            rejected = true;
        }
        require(rejected, "missing values silently accepted");
        input.protocol = "SL651";
        input.valuesJson = R"({"function_code":"2F","values":{ }})";
        service::telemetry::contract::normalize(input);
        require(service::telemetry::contract::Observation(input).activityOnly(), "SL651 heartbeat was treated as an element sample");
        input.valuesJson = R"({"function_code":"32","values":{}})";
        require(service::telemetry::contract::Observation(input).activityOnly(), "SL651 empty report would create an empty history row");
        input.valuesJson = R"({"function_code":"32","values":{"flow":{"value":0}}})";
        require(!service::telemetry::contract::Observation(input).activityOnly(), "SL651 zero measurement was discarded");
        input.valuesJson = R"({"values":{"flow":{"value":null}}})";
        require(!service::telemetry::contract::Observation(input).activityOnly(), "SL651 missing-quality point was discarded");
        input.protocol = "Modbus";
        input.valuesJson = R"({"values":{}})";
        require(!service::telemetry::contract::Observation(input).activityOnly(), "SL651 empty report rule leaked to another protocol");
        input.protocol = "SL651";
        input.deviceId = "00000000-0000-7000-8000-000000000003";
        input.messageId = service::infra::nextUuidV7(uuidState);
        input.rawPayloads = { { 0x7e, 0x7e, 0x01 }, { 0x02, 0x03 } };
        input.valuesJson = R"({"values":{"flow":{"value":1}}})";
        service::telemetry::contract::normalize(input);
        const auto report = input;
        {
            auto malformed = report;
            malformed.causationId = malformed.linkId = malformed.connectionId = malformed.messageId;
            malformed.deviceCode = "device-code";
            malformed.valuesJson = "{\"values\":{\"bad\":{\"value\":\"\xFF\"}}}";
            service::message::StreamMessage entry{ .id = "1-0", .fields = service::message::parsedFields(malformed) };
            bool invalidUtf8 = false;
            try {
                (void)service::message::parsedFrom(entry);
            } catch (const std::runtime_error& error) {
                invalidUtf8 = std::string_view(error.what()).find("UTF-8") != std::string_view::npos;
            }
            require(invalidUtf8, "invalid UTF-8 entered the telemetry stream");
        }
        require(ruvia::uuid::try_parse(report.messageId).has_value(), "report identity is not a UUID");
        input.messageId = service::infra::nextUuidV7(uuidState);
        input.connectionId = service::infra::nextUuidV7(uuidState);
        input.causationId = service::infra::nextUuidV7(uuidState);
        input.occurredAtMs += 5000;
        service::telemetry::contract::normalize(input);
        require(input.messageId == report.messageId, "reconnected retransmission changed identity");
        auto nextRound = report;
        nextRound.acquisitionId = service::infra::nextUuidV7(uuidState);
        service::telemetry::contract::normalize(nextRound);
        require(nextRound.messageId != report.messageId, "identical values collapsed independent scans");
        auto missingIdentity = report;
        missingIdentity.acquisitionId.clear();
        bool missingRejected = false;
        try {
            service::telemetry::contract::normalize(missingIdentity);
        } catch (const std::invalid_argument&) {
            missingRejected = true;
        }
        require(missingRejected, "telemetry without acquisition identity was accepted");
        std::cout << "telemetry contract tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
