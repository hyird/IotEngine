#include <cstdlib>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/model_json.h>

#include "service/features/edge/edge.protocol.h"

namespace {

namespace pb = service::edge::pb;
using service::edge::protocol::TelemetryValues;

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

// BOOL readings are projected as 0/1 like every other numeric point.
void testBooleanProjection() {
    pb::ScalarValue value;
    value.set_bool_value(true);
    require(TelemetryValues::scalarText(value) == "1", "edge BOOL true is not projected as 1");
    value.set_bool_value(false);
    require(TelemetryValues::scalarText(value) == "0", "edge BOOL false is not projected as 0");
    pb::TelemetryRecord record;
    auto* relay = record.add_values();
    relay->set_element_id("relay");
    *relay->mutable_value() = value;
    const auto projected = ruvia::json_value::parse(ruvia::to_json(*TelemetryValues::telemetry(record)));
    require(projected && projected->visit_pointer("/values/relay/value", [](const ruvia::json_value& reading) {
        require(reading.get<int>() == 0, "edge BOOL JSON is not projected as 0");
    }),
            "edge BOOL reading is missing");
}

// Projected telemetry retains each point's reported data type.
void testTelemetryDataType() {
    pb::TelemetryRecord record;
    record.set_protocol(pb::PROTOCOL_MODBUS);
    auto* item = record.add_values();
    item->set_element_id("temperature");
    item->mutable_value()->set_kind(pb::VALUE_DOUBLE);
    item->mutable_value()->set_double_value(21.5);
    const auto projected = ruvia::json_value::parse(ruvia::to_json(*TelemetryValues::telemetry(record)));
    require(projected && projected->visit_pointer("/values/temperature", [](const ruvia::json_value& point) {
        const auto type = point.get<ruvia::model_string>("dataType").take_value();
        require(type && type->view() == "DOUBLE", "edge telemetry does not retain point data types");
    }),
            "telemetry JSON omits the element");
}

void testDerivedScalarTokens() {
    pb::TelemetryRecord record;
    auto* point = record.add_values();
    point->set_element_id("point\"\\\n");
    point->set_derived(true);
    point->set_hidden(true);
    point->mutable_value()->set_string_value("line\n\"quoted\"");
    auto* missing = record.add_values();
    missing->set_element_id("missing");
    auto* invalid = record.add_values();
    invalid->set_element_id("invalid");
    invalid->mutable_value()->set_double_value(std::numeric_limits<double>::infinity());
    const auto projected = ruvia::json_value::parse(ruvia::to_json(*TelemetryValues::telemetry(record)));
    require(projected && projected->visit_pointer("/values/point\"\\\n", [](const ruvia::json_value& reading) {
        const auto value = reading.get<ruvia::model_string>("value").take_value();
        const auto token = reading.get<ruvia::model_string>("value_text").take_value();
        require(value && value->view() == "line\n\"quoted\"", "escaped reading changed");
        require(token && token->view() == R"("line\n\"quoted\"")", "derived text must contain the original JSON token");
        require(reading.get<bool>("visible").take_value() == false, "hidden derived reading was exposed");
    }),
            "escaped point ID changed");
    for (const auto path : { "/values/missing/value", "/values/invalid/value" }) {
        require(projected->visit_pointer(path, [](const ruvia::json_value& reading) {
            require(reading.is_null(), "missing or non-finite readings must be JSON null");
        }),
                "missing or non-finite value field was omitted");
    }
}

void testDecimalTokens() {
    pb::TelemetryRecord record;
    auto* point = record.add_values();
    point->set_element_id("meter");
    point->set_derived(true);
    point->mutable_value()->set_decimal_value("-1234567890123456789.000");
    const auto projected = ruvia::json_value::parse(ruvia::to_json(*TelemetryValues::telemetry(record)));
    require(projected && projected->visit_pointer("/values/meter/value", [](const ruvia::json_value& reading) {
        require(reading.is_number() && reading.view() == "-1234567890123456789.000", "meter decimal lost precision or scale");
    }),
            "meter point is missing");
    for (const auto invalid : { "01", "1.", "1e2", " 1", "0,null", "123456789012345678901234567890123" }) {
        point->mutable_value()->set_decimal_value(invalid);
        try {
            (void)TelemetryValues::telemetry(record);
        } catch (const std::invalid_argument&) {
            continue;
        }
        throw std::runtime_error("invalid meter decimal accepted");
    }
}

void testCommandReadbackProjection() {
    pb::CommandResult result;
    require(!TelemetryValues::commandReadback(result, false), "a command without readings must not publish telemetry");
    auto* missing = result.add_actual_values();
    missing->set_element_id("missing");
    missing->mutable_value();
    require(!TelemetryValues::commandReadback(result, false), "an absent scalar must not erase an existing point");
    auto* actual = result.add_actual_values();
    actual->set_element_id("relay");
    actual->set_name("Relay");
    actual->mutable_value()->set_kind(pb::VALUE_BOOL);
    actual->mutable_value()->set_bool_value(false);
    for (const auto state : { pb::COMMAND_STATE_SUCCEEDED, pb::COMMAND_STATE_READBACK_MISMATCH, pb::COMMAND_STATE_FAILED, pb::COMMAND_STATE_TIMED_OUT }) {
        result.set_state(state);
        const auto json = ruvia::to_json(*TelemetryValues::commandReadback(result, false));
        require(json == "{\"function_code\":\"READBACK\",\"function_name\":\"command readback\",\"direction\":\"UP\",\"values\":{\"relay\":{\"name\":\"Relay\",\"value\":false,\"dataType\":\"BOOL\",\"unit\":\"\"}}}", "command state must not suppress or replace actual readback");
    }
    require(ruvia::to_json(*TelemetryValues::commandReadback(result, true)).find("\"value\":false") != std::string::npos, "external IO readback must retain boolean type");
    actual->mutable_value()->set_kind(pb::VALUE_DECIMAL);
    actual->mutable_value()->set_decimal_value("12345678901234.56");
    require(ruvia::to_json(*TelemetryValues::commandReadback(result, false)).find("\"value\":12345678901234.56") != std::string::npos, "command readback must preserve precise decimals");
    actual->mutable_value()->set_kind(pb::VALUE_DOUBLE);
    actual->mutable_value()->set_double_value(1.2345678901234567);
    require(ruvia::to_json(*TelemetryValues::commandReadback(result, false)).find("\"value\":1.2345678901234567") != std::string::npos, "command readback must retain round-trip double precision");
}

// Heartbeat payload encodings accepted by EdgeNode configuration.
void testPacketBytes() {
    const auto hex = service::edge::protocol::packetBytes("HEX", "0a FF", "heartbeat_payload");
    require(hex.size() == 2 && hex[0] == 0x0a && hex[1] == 0xff, "HEX heartbeat payload decoded incorrectly");
    require(service::edge::protocol::packetBytes("OFF", "AA", "heartbeat_payload").empty(), "OFF heartbeat payload must be empty");
    const auto ascii = service::edge::protocol::packetBytes("ASCII", "ok", "heartbeat_payload");
    require(ascii.size() == 2 && ascii[0] == 'o', "ASCII heartbeat payload decoded incorrectly");
}

} // namespace

int main() {
    try {
        testBooleanProjection();
        testTelemetryDataType();
        testDerivedScalarTokens();
        testDecimalTokens();
        testCommandReadbackProjection();
        testPacketBytes();
        std::cout << "edge projector tests passed\n";
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        std::cerr << "edge projector test failed: " << error.what() << '\n';
        return EXIT_FAILURE;
    }
}
