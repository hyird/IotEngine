#pragma once

#include <array>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <edge.pb.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <locale>
#include <nanopb.pb.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/binary_text_encoding.h>

#include "service/common/edge/edge.message.h"
#include "service/common/types/uuid.h"
#include "service/utils/json.h"
#include "service/utils/number.h"

#ifdef GetMessage
#undef GetMessage
#endif

namespace service::edge {
namespace pb = ::iot::edge::v1;
}

namespace service::edge::protocol {

class TelemetryValues final {
  public:
    static std::string protocolName(pb::Protocol value);

    static std::string scalarJson(const pb::ScalarValue& value);

    static std::string scalarKind(const pb::ScalarValue& value);

    static std::string scalarText(const pb::ScalarValue& value);

    static std::string telemetryJson(const pb::TelemetryRecord& record) {
        return telemetryJson(record.protocol(), record.function_code(), record.function_name(), record.direction(), record.values(), false);
    }

    // A command outcome may contain actual readings even when the write failed or
    // mismatched. Missing scalars are not readings and must not erase latest values.
    static std::string commandReadbackJson(const pb::CommandResult& result, bool externalIo);

  private:
    static std::string telemetryJson(pb::Protocol protocol, std::string_view functionCode, std::string_view functionName, std::string_view direction, const google::protobuf::RepeatedPtrField<pb::TelemetryValue>& values, bool readback);
};

inline constexpr bool supportsProtocolVersion(std::uint32_t version) noexcept {
    return version == service::message::edge::kProtocolVersion;
}

inline constexpr bool terminalCommandResultState(pb::CommandState state) noexcept {
    return state == pb::COMMAND_STATE_SUCCEEDED ||
        state == pb::COMMAND_STATE_READBACK_MISMATCH ||
        state == pb::COMMAND_STATE_DEVICE_OFFLINE ||
        state == pb::COMMAND_STATE_TIMED_OUT ||
        state == pb::COMMAND_STATE_REJECTED || state == pb::COMMAND_STATE_FAILED;
}

inline constexpr bool persistableCommandResult(pb::CommandState state, bool writeAckMissing) noexcept {
    return writeAckMissing || terminalCommandResultState(state);
}

inline bool containsCaseInsensitive(std::string_view text, std::string_view needle) noexcept {
    if (needle.empty()) {
        return true;
    }
    for (std::size_t start = 0; start + needle.size() <= text.size(); ++start) {
        bool matches = true;
        for (std::size_t offset = 0; offset < needle.size(); ++offset) {
            if (std::tolower(static_cast<unsigned char>(text[start + offset])) !=
                std::tolower(static_cast<unsigned char>(needle[offset]))) {
                matches = false;
                break;
            }
        }
        if (matches) {
            return true;
        }
    }
    return false;
}

inline std::string_view commandResultDomainState(pb::CommandState state, bool writeAckMissing, std::string_view message) noexcept {
    if (writeAckMissing) {
        return "UNKNOWN";
    }
    if (state == pb::COMMAND_STATE_READBACK_MISMATCH ||
        (containsCaseInsensitive(message, "readback") &&
         containsCaseInsensitive(message, "mismatch"))) {
        return "READBACK_MISMATCH";
    }
    if (state == pb::COMMAND_STATE_SUCCEEDED) {
        return "SUCCEEDED";
    }
    if (containsCaseInsensitive(message, "readback")) {
        return "UNKNOWN";
    }
    if (state == pb::COMMAND_STATE_DEVICE_OFFLINE || state == pb::COMMAND_STATE_REJECTED) {
        return "REJECTED";
    }
    if (state == pb::COMMAND_STATE_FAILED) {
        return "FAILED";
    }
    return "UNKNOWN";
}

inline bool validImei(std::string_view imei) {
    if (imei.size() != 15) {
        return false;
    }
    unsigned sum = 0;
    for (std::size_t index = 0; index < imei.size(); ++index) {
        if (imei[index] < '0' || imei[index] > '9') {
            return false;
        }
        unsigned digit = static_cast<unsigned>(imei[index] - '0');
        if ((index & 1U) != 0U) {
            digit *= 2U;
            if (digit > 9U) {
                digit -= 9U;
            }
        }
        sum += digit;
    }
    return sum % 10U == 0U;
}

inline bool validSessionPlatformId(std::string_view value) noexcept {
    if (value.size() != 16) {
        return false;
    }
    for (const unsigned char byte : value) {
        if (byte != 0) {
            return true;
        }
    }
    return false;
}

inline std::string debugAcquisitionId(std::string_view nodeId, const pb::RawPacket& packet) {
    (void)nodeId;
    if (packet.packet_id().size() != 16) {
        throw std::invalid_argument("debug packet ID is required");
    }
    if (packet.acquisition_id().size() != 16) {
        throw std::invalid_argument("invalid debug acquisition ID");
    }
    return service::common::uuidText(packet.acquisition_id());
}

inline std::string bytes(const std::uint8_t* data, std::size_t size) {
    if (size == 0) {
        return {};
    }
    return { reinterpret_cast<const char*>(data), size };
}

// Device heartbeat payload text ("OFF" / "ASCII" / "HEX") as configured in the device model.
inline std::vector<std::uint8_t> packetBytes(std::string_view mode, std::string_view content, std::string_view name) {
    std::vector<std::uint8_t> output;
    if (mode == "OFF" || content.empty()) {
        return output;
    }
    if (mode == "ASCII") {
        output.assign(content.begin(), content.end());
        return output;
    }
    if (mode != "HEX") {
        throw std::runtime_error("invalid edge config packet mode: " + std::string(name));
    }

    int high = -1;
    for (const char character : content) {
        if (character == ' ' || character == '\t' || character == '\r' || character == '\n') {
            continue;
        }
        const int digit = ruvia::decode_hex_nibble(character);
        if (digit < 0) {
            throw std::runtime_error("invalid edge config hex: " + std::string(name));
        }
        if (high < 0) {
            high = digit;
        } else {
            output.push_back(static_cast<std::uint8_t>((high << 4U) | digit));
            high = -1;
        }
    }
    if (high >= 0) {
        throw std::runtime_error("invalid edge config hex: " + std::string(name));
    }
    return output;
}

inline void packet(std::string* output, std::string_view mode, std::string_view content, std::string_view name) {
    const auto value = packetBytes(mode, content, name);
    output->assign(protocol::bytes(value.data(), value.size()));
}

inline double number(std::string_view value, double fallback = 0.0) {
    if (value.empty()) {
        return fallback;
    }
    const auto result = service::utils::decimal(value);
    return result.value_or(fallback);
}

inline bool fitsNanopbLimits(const google::protobuf::Message& message) {
    const auto* descriptor = message.GetDescriptor();
    const auto* reflection = message.GetReflection();
    for (int fieldIndex = 0; fieldIndex < descriptor->field_count(); ++fieldIndex) {
        const auto* field = descriptor->field(fieldIndex);
        const auto& options = field->options();
        const NanoPBOptions* limits =
            options.HasExtension(::nanopb) ? &options.GetExtension(::nanopb) : nullptr;
        const int count = field->is_repeated() ? reflection->FieldSize(message, field)
                                               : (reflection->HasField(message, field) ? 1 : 0);
        if (limits && field->is_repeated() && limits->has_max_count() &&
            count > limits->max_count()) {
            return false;
        }
        for (int index = 0; index < count; ++index) {
            if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_STRING) {
                const auto& value = field->is_repeated()
                    ? reflection->GetRepeatedStringReference(
                          message,
                          field,
                          index,
                          nullptr
                      )
                    : reflection->GetStringReference(message, field, nullptr);
                const auto limit =
                    field->type() == google::protobuf::FieldDescriptor::TYPE_BYTES
                    ? (limits && limits->has_max_size() ? limits->max_size() : -1)
                    : (limits && limits->has_max_length() ? limits->max_length() : -1);
                if (limit >= 0 && value.size() > static_cast<std::size_t>(limit)) {
                    return false;
                }
            } else if (field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE) {
                const auto& value =
                    field->is_repeated() ? reflection->GetRepeatedMessage(message, field, index)
                                         : reflection->GetMessage(message, field);
                if (!fitsNanopbLimits(value)) {
                    return false;
                }
            }
        }
    }
    return true;
}

inline pb::Envelope outbound(std::string_view messageId, std::int64_t createdAtMs, std::string_view platformId, std::string_view nodeId, std::uint64_t epoch = 0, std::uint64_t sequence = 0) {
    pb::Envelope result;
    result.set_protocol_version(service::message::edge::kProtocolVersion);
    result.set_session_epoch(epoch);
    result.set_sequence(sequence);
    result.set_created_at_ms(createdAtMs);
    std::uint8_t message[16]{};
    if (service::common::uuidBytes(messageId, message)) {
        result.set_message_id(bytes(message, 16));
    }
    std::uint8_t platform[16]{};
    std::uint8_t node[16]{};
    if (service::common::uuidBytes(platformId, platform)) {
        result.set_platform_id(bytes(platform, 16));
    }
    if (service::common::uuidBytes(nodeId, node)) {
        result.set_node_id(bytes(node, 16));
    }
    return result;
}

inline void bindSession(pb::Envelope& envelope, std::string_view platformBytes, std::string_view nodeBytes, std::uint64_t epoch, std::uint64_t sequence) {
    envelope.set_protocol_version(service::message::edge::kProtocolVersion);
    envelope.set_session_epoch(epoch);
    envelope.set_sequence(sequence);
    envelope.set_platform_id(platformBytes);
    envelope.set_node_id(nodeBytes);
}

inline bool decode(std::string_view wire, pb::Envelope& output) {
    output.Clear();
    if (wire.size() > service::message::edge::kMaxMessageSize ||
        !output.ParseFromArray(wire.data(), static_cast<int>(wire.size())) ||
        !output.IsInitialized() || !fitsNanopbLimits(output)) {
        output.Clear();
        return false;
    }
    return true;
}

inline std::string encode(const pb::Envelope& input) {
    const auto size = input.ByteSizeLong();
    if (size == 0 || size > service::message::edge::kMaxMessageSize || !fitsNanopbLimits(input)) {
        return {};
    }
    std::string wire;
    if (!input.SerializeToString(&wire)) {
        return {};
    }
    return wire;
}

} // namespace service::edge::protocol
