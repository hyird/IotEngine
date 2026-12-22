#include "service/features/collector/snapshot/snapshot.protocol.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string_view>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/decimal_text.h>

#include "service/common/messaging/stream.h"
#include "service/common/telemetry/defaults.h"
#include "service/features/collector/collector.config.h"
#include "service/utils/hex.h"

namespace service::collector::config {

// 确定性的内容签名用于按需投影去重，不是安全散列。格式标识也参与签名，
// 确保旧无序 Set 快照在启动投影时一次切换为有序 List，而不复用旧活动版本。
std::string signature(const RuntimeSnapshot& snapshot) {
    std::uint64_t value = 14695981039346656037ULL;
    const auto byte = [&value](std::uint8_t input) {
        value ^= input;
        value *= 1099511628211ULL;
    };
    const auto number = [&byte](std::uint64_t input) {
        for (std::size_t shift = 0; shift < sizeof(input) * 8; shift += 8) {
            byte(static_cast<std::uint8_t>(input >> shift));
        }
    };
    const auto text = [&number, &byte](std::string_view input) {
        number(input.size());
        for (const auto character : input) {
            byte(static_cast<std::uint8_t>(character));
        }
    };
    const auto bytes = [&number, &byte](const std::vector<std::uint8_t>& input) {
        number(input.size());
        for (const auto character : input) {
            byte(character);
        }
    };
    const auto integer = [&number](std::int64_t input) {
        number(static_cast<std::uint64_t>(input));
    };

    text("ordered-device-model-occurrences-v1");
    number(snapshot.links.size());
    for (const auto& link : snapshot.links) {
        text(link.id);
        text(link.name);
        text(link.mode);
        text(link.protocol);
        text(link.ip);
        number(link.port);
        text(link.status);
        number(link.debugEnabled);
        number(link.targets.size());
        for (const auto& target : link.targets) {
            text(target.id);
            text(target.name);
            text(target.ip);
            number(target.port);
            text(target.status);
            text(target.mqttConfig);
        }
    }
    number(snapshot.devices.size());
    for (const auto& device : snapshot.devices) {
        text(device.id);
        text(device.modelId);
        text(device.code);
        text(device.name);
        text(device.linkId);
        text(device.linkMode);
        text(device.targetId);
        text(device.protocol);
        text(device.timezone);
        text(device.sl651ResponseMode);
        number(device.debugEnabled);
        integer(device.onlineTimeout);
        text(device.heartbeatMode);
        bytes(device.heartbeatBytes);
        text(device.registrationMode);
        bytes(device.registrationBytes);
        text(device.modbusMode);
        number(device.slaveId);
        integer(device.modbusMergeGap);
        integer(device.modbusMaxQuantity);
        text(device.s7ConnectionMode);
        text(device.s7ConnectionType);
        integer(device.s7Rack);
        integer(device.s7Slot);
        text(device.s7LocalTsap);
        text(device.s7RemoteTsap);
        integer(device.s7HandshakeTimeoutMs);
        integer(device.s7DirectProbeTimeoutMs);
        text(device.s7ProbeMode);
        for (const auto& field : ConnectionConfig::fields(device)) {
            text(field.name);
            text(field.value);
        }
        integer(device.readInterval);
        text(device.calculationConfig);
        text(device.parameters);
        text(device.storagePolicy);
        integer(device.storageIntervalSeconds);
        integer(device.commandFastReadDuration);
        integer(device.commandFastReadInterval);
        number(device.elements.size());
        for (const auto& element : device.elements) {
            text(element.configKey);
            text(element.id);
            text(element.name);
            text(element.unit);
            text(element.dataType);
            text(element.byteOrder);
            text(element.registerType);
            text(element.mqttField);
            integer(element.address);
            integer(element.quantity);
            integer(element.decimals);
            number(element.writable ? 1 : 0);
            text(element.area);
            integer(element.dbNumber);
            integer(element.start);
            integer(element.startBit);
            integer(element.size);
            text(element.functionCode);
            text(element.direction);
            text(element.guideHex);
            text(element.positionMode);
            integer(element.byteOffset);
            text(element.encoding);
            integer(element.length);
            integer(element.digits);
            number(element.responseElement ? 1 : 0);
        }
    }
    number(snapshot.realtimeDevices.size());
    for (const auto& device : snapshot.realtimeDevices) {
        text(device.id);
        text(device.code);
        text(device.name);
        number(device.points.size());
        for (const auto& point : device.points) {
            text(point.id);
            text(point.name);
            text(point.unit);
        }
    }
    std::array<char, 16> output{};
    for (std::size_t index = 0; index < output.size(); ++index) {
        output[index] = ruvia::lower_hex_digit(static_cast<int>((value >> ((output.size() - index - 1) * 4)) & 0x0F));
    }
    return { output.data(), output.size() };
}

namespace {

std::string_view field(const std::vector<message::StreamField>& fields, std::string_view name) noexcept {
    for (const auto& value : fields) {
        if (value.name == name) {
            return value.value;
        }
    }
    return {};
}

std::int64_t integer(const std::vector<message::StreamField>& fields, std::string_view name, std::int64_t fallback = 0) {
    const auto value = field(fields, name);
    if (value.empty()) {
        return fallback;
    }
    const auto result = ruvia::parse_integer<std::int64_t>(value);
    if (!result) {
        throw std::runtime_error("invalid runtime integer: " + std::string(name));
    }
    return *result;
}

std::int64_t integerInRange(const std::vector<message::StreamField>& fields, std::string_view name, std::int64_t minimum, std::int64_t maximum, std::int64_t fallback = 0) {
    const auto value = integer(fields, name, fallback);
    if (value < minimum || value > maximum) {
        throw std::runtime_error("invalid runtime integer range: " + std::string(name));
    }
    return value;
}

bool boolean(const std::vector<message::StreamField>& fields, std::string_view name, bool fallback = false) {
    const auto value = field(fields, name);
    if (value.empty()) {
        return fallback;
    }
    if (value == "0") {
        return false;
    }
    if (value == "1") {
        return true;
    }
    throw std::runtime_error("invalid runtime boolean: " + std::string(name));
}

std::vector<std::uint8_t> hexBytes(const std::vector<message::StreamField>& fields, std::string_view name) {
    const auto value = field(fields, name);
    auto result = utils::fromHex(value);
    if (result.empty() && !value.empty()) {
        throw std::runtime_error("invalid runtime hex: " + std::string(name));
    }
    return result;
}

} // namespace

DeviceDefinition SnapshotCodec::device(const std::vector<message::StreamField>& fields) {
    DeviceDefinition result;
    result.id = field(fields, "id");
    result.modelId = field(fields, "model_id");
    result.code = field(fields, "code");
    result.name = field(fields, "name");
    result.linkId = field(fields, "link_id");
    result.linkMode = field(fields, "link_mode");
    result.targetId = field(fields, "target_id");
    result.protocol = field(fields, "protocol");
    result.timezone = field(fields, "timezone");
    result.debugEnabled = field(fields, "debug_enabled") == "1";
    result.sl651ResponseMode = field(fields, "sl651_response_mode");
    if (result.sl651ResponseMode.empty()) {
        result.sl651ResponseMode = "M1";
    }
    result.onlineTimeout = integer(fields, "online_timeout", 300);
    result.heartbeatMode = field(fields, "heartbeat_mode");
    result.heartbeatBytes = hexBytes(fields, "heartbeat_hex");
    result.registrationMode = field(fields, "registration_mode");
    result.registrationBytes = hexBytes(fields, "registration_hex");
    result.modbusMode = field(fields, "modbus_mode");
    result.slaveId = static_cast<std::uint8_t>(integerInRange(fields, "slave_id", 0, 255, 1));
    result.modbusMergeGap = integer(fields, "modbus_merge_gap", 100);
    result.modbusMaxQuantity = integer(fields, "modbus_max_quantity", 125);
    result.s7ConnectionMode = field(fields, "s7_connection_mode");
    result.s7ConnectionType = field(fields, "s7_connection_type");
    result.s7Rack = integer(fields, "s7_rack");
    result.s7Slot = integer(fields, "s7_slot", 1);
    result.s7LocalTsap = field(fields, "s7_local_tsap");
    result.s7RemoteTsap = field(fields, "s7_remote_tsap");
    result.s7HandshakeTimeoutMs = integer(fields, "s7_handshake_timeout_ms", 5000);
    result.s7DirectProbeTimeoutMs = integer(fields, "s7_direct_probe_timeout_ms", 5000);
    result.s7ProbeMode = field(fields, "s7_probe_mode");
    if (result.s7ProbeMode.empty()) {
        result.s7ProbeMode = "STANDARD";
    }
    ConnectionConfig::apply(result, fields);
    result.readInterval = integer(fields, "read_interval", 300);
    result.calculationConfig = field(fields, "calculation_config");
    result.parameters = field(fields, "parameters");
    if (result.parameters.empty()) {
        result.parameters = "{}";
    }
    result.storagePolicy = field(fields, "storage_policy");
    if (result.storagePolicy != "report" && result.storagePolicy != "change") {
        throw std::runtime_error("invalid runtime storage policy");
    }
    result.storageIntervalSeconds = integerInRange(fields, "storage_interval_seconds", 0, message::kStorageIntervalSecondsMaximum, 0);
    result.commandFastReadDuration = integer(fields, "command_fast_read_duration", 60);
    result.commandFastReadInterval = integer(fields, "command_fast_read_interval", 1);
    return result;
}

ElementDefinition SnapshotCodec::element(const std::vector<message::StreamField>& fields) {
    ElementDefinition result;
    result.configKey = field(fields, "config_key");
    result.id = field(fields, "id");
    result.name = field(fields, "name");
    result.unit = field(fields, "unit");
    result.dataType = field(fields, "data_type");
    result.byteOrder = field(fields, "byte_order");
    result.registerType = field(fields, "register_type");
    result.mqttField = field(fields, "mqtt_field");
    result.address = integer(fields, "address");
    result.quantity = integer(fields, "quantity");
    result.decimals = integer(fields, "decimals", -1);
    result.writable = boolean(fields, "writable");
    result.area = field(fields, "area");
    result.dbNumber = integer(fields, "db_number");
    result.start = integer(fields, "start");
    result.startBit = integer(fields, "start_bit");
    result.size = integer(fields, "size");
    result.functionCode = field(fields, "function_code");
    result.direction = field(fields, "direction");
    result.guideHex = field(fields, "guide_hex");
    result.positionMode = field(fields, "position_mode");
    if (result.positionMode.empty()) {
        result.positionMode = "GUIDE";
    }
    result.byteOffset = integer(fields, "byte_offset", 0);
    result.encoding = field(fields, "encoding");
    result.length = integer(fields, "length");
    result.digits = integer(fields, "digits");
    result.responseElement = boolean(fields, "response_element");
    return result;
}

LinkDefinition SnapshotCodec::link(const std::vector<message::StreamField>& fields) {
    LinkDefinition link;
    link.id = field(fields, "id");
    link.name = field(fields, "name");
    link.mode = field(fields, "mode");
    link.protocol = field(fields, "protocol");
    link.ip = field(fields, "ip");
    link.port = static_cast<std::uint16_t>(integer(fields, "port"));
    link.status = field(fields, "status");
    link.debugEnabled = field(fields, "debug_enabled") == "1";
    return link;
}

LinkTargetDefinition SnapshotCodec::target(const std::vector<message::StreamField>& targetFields) {
    LinkTargetDefinition target;
    target.id = field(targetFields, "id");
    target.name = field(targetFields, "name");
    target.ip = field(targetFields, "ip");
    target.port = static_cast<std::uint16_t>(integer(targetFields, "port"));
    target.status = field(targetFields, "status");
    const auto mqttConfig = field(targetFields, "mqtt_config");
    target.mqttConfig = mqttConfig.empty() ? "{}" : std::string(mqttConfig);
    return target;
}

} // namespace service::collector::config
