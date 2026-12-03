#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace modbus_server {

enum class RegisterArea { coil,
                          discreteInput,
                          holding,
                          input };
enum class ValueType { boolean,
                       int16,
                       uint16,
                       int32,
                       uint32,
                       float32,
                       int64,
                       uint64,
                       float64 };

struct PointMapping {
    std::string elementId;
    RegisterArea area;
    std::uint16_t address;
    ValueType type;
    bool writable;
    std::string mqttMessageId{};
    bool readable = true;
};

std::uint16_t valueWidth(ValueType type);
void validateMappings(std::span<const PointMapping> mappings);
// The byte representation is a single 0/1 byte for bits, or network byte order for registers.
std::vector<std::uint8_t> encodeValue(ValueType type, std::string_view text);
std::string decodeValue(ValueType type, std::span<const std::uint8_t> bytes);

} // namespace modbus_server
