#include "service/features/edge/edge.protocol.h"

namespace service::edge::protocol {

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

auto TelemetryValues::scalarJson(const pb::ScalarValue& value) -> std::string {
    switch (value.value_case()) {
        case pb::ScalarValue::kBoolValue:
            return value.bool_value() ? "1" : "0";
        case pb::ScalarValue::kSignedValue:
            return std::to_string(value.signed_value());
        case pb::ScalarValue::kUnsignedValue:
            return std::to_string(value.unsigned_value());
        case pb::ScalarValue::kDoubleValue: {
            if (!std::isfinite(value.double_value())) {
                return "null";
            }
            std::ostringstream output;
            output.imbue(std::locale::classic());
            output.precision(15);
            output << value.double_value();
            return output.str();
        }
        case pb::ScalarValue::kStringValue:
            return "\"" + service::utils::jsonEscape(value.string_value()) + "\"";
        case pb::ScalarValue::kDecimalValue: {
            const auto& text = value.decimal_value();
            std::size_t index = !text.empty() && text[0] == '-' ? 1 : 0;
            if (index == text.size() || text.size() > 32) {
                throw std::invalid_argument("invalid decimal telemetry");
            }
            const auto start = index;
            while (index < text.size() && text[index] >= '0' && text[index] <= '9') {
                ++index;
            }
            if (index == start || (index - start > 1 && text[start] == '0')) {
                throw std::invalid_argument("invalid decimal telemetry");
            }
            if (index < text.size() && text[index] == '.') {
                const auto fraction = ++index;
                while (index < text.size() && text[index] >= '0' && text[index] <= '9') {
                    ++index;
                }
                if (fraction == index) {
                    throw std::invalid_argument("invalid decimal telemetry");
                }
            }
            if (index != text.size()) {
                throw std::invalid_argument("invalid decimal telemetry");
            }
            return text;
        }
        case pb::ScalarValue::kBytesValue:
            return "\"" + ruvia::encode_lower_hex(value.bytes_value()) + "\"";
        default:
            return "null";
    }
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
        case pb::ScalarValue::kDoubleValue: {
            if (!std::isfinite(value.double_value())) {
                return {};
            }
            std::ostringstream output;
            output.imbue(std::locale::classic());
            output.precision(15);
            output << value.double_value();
            return output.str();
        }
        case pb::ScalarValue::kStringValue:
            return value.string_value();
        case pb::ScalarValue::kDecimalValue:
            return scalarJson(value);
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
    std::string output = "{\"function_code\":\"" +
        service::utils::jsonEscape(functionCode) +
        "\",\"function_name\":\"" +
        service::utils::jsonEscape(functionName) + "\",\"direction\":\"" +
        service::utils::jsonEscape(direction) + "\",\"values\":{";
    bool first = true;
    for (const auto& item : values) {
        if (readback && (item.element_id().empty() || !item.has_value() || item.value().value_case() == pb::ScalarValue::VALUE_NOT_SET)) {
            continue;
        }
        std::string valueJson = item.has_value() ? scalarJson(item.value()) : "null";
        std::string dataType = item.has_value() ? scalarKind(item.value()) : "UNSPECIFIED";
        if (!item.encoding().empty()) {
            if (protocol != pb::PROTOCOL_SL651 || item.has_value() ||
                item.encoded_value().empty() || item.encoded_value().size() > 8192) {
                throw std::runtime_error("invalid edge SL651 binary element");
            }
            const auto& bytes = item.encoded_value();
            std::string decoded;
            if (item.encoding() == "HEX" || item.encoding() == "DICT") {
                decoded = ruvia::encode_lower_hex(bytes);
                for (char& digit : decoded) {
                    if (digit >= 'a' && digit <= 'f') {
                        digit = static_cast<char>(digit - 'a' + 'A');
                    }
                }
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
            valueJson = "\"" + service::utils::jsonEscape(decoded) + "\"";
            dataType = item.encoding();
        } else if (!item.encoded_value().empty()) {
            throw std::runtime_error("edge binary element has no encoding");
        }
        if ((readback || item.derived() || protocol == pb::PROTOCOL_EXTERNAL_IO) && item.has_value()) {
            if (item.value().value_case() == pb::ScalarValue::kBoolValue) {
                valueJson = item.value().bool_value() ? "true" : "false";
            } else if (item.value().value_case() == pb::ScalarValue::kDoubleValue) {
                if (!std::isfinite(item.value().double_value())) {
                    valueJson = "null";
                } else {
                    char buffer[64];
                    const auto result = std::to_chars(buffer, buffer + sizeof(buffer), item.value().double_value());
                    if (result.ec != std::errc{}) {
                        throw std::runtime_error("cannot serialize derived number");
                    }
                    valueJson.assign(buffer, result.ptr);
                }
            }
        }
        if (!first) {
            output.push_back(',');
        }
        output += "\"" + service::utils::jsonEscape(item.element_id()) + "\":{\"name\":\"" +
            service::utils::jsonEscape(item.name()) + "\",\"value\":" +
            valueJson +
            ",\"dataType\":\"" +
            service::utils::jsonEscape(dataType) +
            "\"" +
            ",\"unit\":\"" + service::utils::jsonEscape(item.unit()) + "\"";
        if (item.derived()) {
            output += ",\"derived\":true,\"visible\":" + std::string(item.hidden() ? "false" : "true") +
                ",\"value_text\":" + service::utils::jsonQuoted(valueJson) +
                ",\"quality\":" + service::utils::jsonQuoted(item.quality()) + ",\"sample_time_ms\":" + std::to_string(item.sample_time_ms());
        } else if (protocol == pb::PROTOCOL_EXTERNAL_IO) {
            output += ",\"visible\":" + std::string(item.hidden() ? "false" : "true");
        }
        output += '}';
        first = false;
    }
    if (readback && first) {
        return {};
    }
    output += "}}";
    return output;
}

} // namespace service::edge::protocol
