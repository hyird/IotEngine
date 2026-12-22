#include "service/features/edge/edge.protocol.h"

#include <cmath>
#include <utility>

#include <ruvia/model_json.h>

namespace service::edge::protocol {
namespace {

RUVIA_MODEL(
    ProjectedPoint,
    RUVIA_REQUIRED_FIELD(name, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(value, ruvia::json_value, RUVIA_NULLABLE),
    RUVIA_REQUIRED_FIELD(dataType, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(unit, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(derived, bool),
    RUVIA_OPTIONAL_FIELD(visible, bool),
    RUVIA_OPTIONAL_FIELD(value_text, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(quality, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(sample_time_ms, std::int64_t)
);

RUVIA_MODEL(
    ProjectedTelemetry,
    RUVIA_REQUIRED_FIELD(function_code, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(function_name, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(direction, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(values, ruvia::model_map<ProjectedPoint>)
);

// The meter sends fixed-point text. Preserve its scale and all significant digits.
ruvia::json_value decimalValue(std::string_view text) {
    if (text.size() > 32 || text.find_first_not_of("-0123456789.") != std::string_view::npos) {
        throw std::invalid_argument("invalid decimal telemetry");
    }
    auto number = ruvia::json_value::parse(text);
    if (!number || !number->is_number()) {
        throw std::invalid_argument("invalid decimal telemetry");
    }
    return std::move(*number);
}

ruvia::json_value projectedScalar(const pb::ScalarValue& value, bool nativeBoolean) {
    switch (value.value_case()) {
        case pb::ScalarValue::kBoolValue:
            return ruvia::json_value::parse(nativeBoolean ? ruvia::to_json(value.bool_value()) : ruvia::to_json(int(value.bool_value()))).value();
        case pb::ScalarValue::kSignedValue:
            return ruvia::json_value::parse(ruvia::to_json(value.signed_value())).value();
        case pb::ScalarValue::kUnsignedValue:
            return ruvia::json_value::parse(ruvia::to_json(value.unsigned_value())).value();
        case pb::ScalarValue::kDoubleValue:
            return ruvia::json_value::parse(ruvia::to_json(value.double_value())).value();
        case pb::ScalarValue::kStringValue:
            return ruvia::json_value::parse(ruvia::to_json(ruvia::model_string(value.string_value()))).value();
        case pb::ScalarValue::kDecimalValue:
            return decimalValue(value.decimal_value());
        case pb::ScalarValue::kBytesValue:
            return ruvia::json_value::parse(ruvia::to_json(ruvia::model_string(ruvia::encode_lower_hex(value.bytes_value())))).value();
        default:
            return {};
    }
}

ruvia::json_value projectedValue(pb::Protocol protocol, const pb::TelemetryValue& item, bool readback) {
    const auto& bytes = item.encoded_value();
    if (item.encoding().empty()) {
        if (!bytes.empty()) {
            throw std::runtime_error("edge binary element has no encoding");
        }
        return projectedScalar(item.value(), readback || item.derived() || protocol == pb::PROTOCOL_EXTERNAL_IO);
    }
    if (protocol != pb::PROTOCOL_SL651 || item.has_value() || bytes.empty() || bytes.size() > 8192) {
        throw std::runtime_error("invalid edge SL651 binary element");
    }
    std::string decoded;
    if (item.encoding() == "HEX" || item.encoding() == "DICT") {
        decoded = ruvia::encode_upper_hex(bytes);
    } else if (item.encoding() == "JPEG") {
        if (bytes.size() <= 2 || static_cast<unsigned char>(bytes[0]) != 0xFF ||
            static_cast<unsigned char>(bytes[1]) != 0xD8) {
            decoded = "INVALID_JPEG";
        } else {
            decoded = "data:image/jpeg;base64," + ruvia::base64_encode(bytes);
        }
    } else {
        throw std::runtime_error("unsupported edge binary encoding");
    }
    return ruvia::json_value::parse(ruvia::to_json(ruvia::model_string(std::move(decoded)))).value();
}

} // namespace

auto TelemetryValues::protocolName(pb::Protocol value) -> std::string {
    if (value == pb::PROTOCOL_MODBUS) {
        return "Modbus";
    }
    if (value == pb::PROTOCOL_S7) {
        return "S7";
    }
    if (value == pb::PROTOCOL_SL651) {
        return "SL651";
    }
    if (value == pb::PROTOCOL_MC) {
        return "MC";
    }
    if (value == pb::PROTOCOL_FINS) {
        return "FINS";
    }
    if (value == pb::PROTOCOL_DLT645) {
        return "DLT645";
    }
    if (value == pb::PROTOCOL_EXTERNAL_IO) {
        return "ExternalIO";
    }
    return {};
}

auto TelemetryValues::scalarKind(const pb::ScalarValue& value) -> std::string {
    switch (value.kind()) {
        case pb::VALUE_BOOL:
            return "BOOL";
        case pb::VALUE_SIGNED:
            return "SIGNED";
        case pb::VALUE_UNSIGNED:
            return "UNSIGNED";
        case pb::VALUE_DOUBLE:
            return "DOUBLE";
        case pb::VALUE_STRING:
            return "STRING";
        case pb::VALUE_DECIMAL:
            return "DECIMAL";
        case pb::VALUE_BYTES:
            return "BYTES";
        default:
            return "UNSPECIFIED";
    }
}

auto TelemetryValues::scalarText(const pb::ScalarValue& value) -> std::string {
    switch (value.value_case()) {
        case pb::ScalarValue::kBoolValue:
            return value.bool_value() ? "1" : "0";
        case pb::ScalarValue::kSignedValue:
            return std::to_string(value.signed_value());
        case pb::ScalarValue::kUnsignedValue:
            return std::to_string(value.unsigned_value());
        case pb::ScalarValue::kDoubleValue:
            return std::isfinite(value.double_value()) ? ruvia::to_json(value.double_value()) : std::string{};
        case pb::ScalarValue::kStringValue:
            return value.string_value();
        case pb::ScalarValue::kDecimalValue:
            return decimalValue(value.decimal_value()).take_string();
        case pb::ScalarValue::kBytesValue:
            return ruvia::encode_lower_hex(value.bytes_value());
        default:
            return {};
    }
}

auto TelemetryValues::commandReadbackJson(const pb::CommandResult& result, bool externalIo) -> std::string {
    if (result.actual_values().empty()) {
        return {};
    }
    return telemetryJson(externalIo ? pb::PROTOCOL_EXTERNAL_IO : pb::PROTOCOL_UNSPECIFIED, "READBACK", "command readback", "UP", result.actual_values(), true);
}

auto TelemetryValues::telemetryJson(pb::Protocol protocol, std::string_view functionCode, std::string_view functionName, std::string_view direction, const google::protobuf::RepeatedPtrField<pb::TelemetryValue>& values, bool readback) -> std::string {
    ProjectedTelemetry telemetry;
    auto& points = telemetry.ensure<"values">();
    points.reserve(values.size());
    for (const auto& item : values) {
        if (readback && (item.element_id().empty() || !item.has_value() || item.value().value_case() == pb::ScalarValue::VALUE_NOT_SET)) {
            continue;
        }
        auto value = projectedValue(protocol, item, readback);
        auto& point = points.insert_or_assign(item.element_id());
        point.set<"name">(item.name()).set<"unit">(item.unit());
        if (item.encoding().empty()) {
            point.set<"dataType">(scalarKind(item.value()));
        } else {
            point.set<"dataType">(item.encoding());
        }
        if (item.derived()) {
            point.set<"derived">(true)
                .set<"visible">(!item.hidden())
                .set<"value_text">(value.view())
                .set<"quality">(item.quality())
                .set<"sample_time_ms">(item.sample_time_ms());
        } else if (protocol == pb::PROTOCOL_EXTERNAL_IO) {
            point.set<"visible">(!item.hidden());
        }
        point.set<"value">(std::move(value));
    }
    if (readback && points.empty()) {
        return {};
    }
    telemetry.set<"function_code">(functionCode).set<"function_name">(functionName).set<"direction">(direction);
    return ruvia::to_json(telemetry);
}

} // namespace service::edge::protocol
