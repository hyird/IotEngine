#pragma once

#include <cstdint>
#include <span>
#include <variant>
#include <vector>

namespace modbus_server {

struct ModbusRequest {
    std::uint8_t function;
    std::uint16_t address;
    std::uint16_t quantity;
    // For bit writes, one byte per bit; for register writes, network order.
    std::vector<std::uint8_t> values;
};

enum class ModbusError : std::uint8_t {
    illegalFunction = 1,
    illegalAddress = 2,
    illegalValue = 3,
    deviceFailure = 4,
    deviceBusy = 6,
    gatewayUnavailable = 10,
    gatewayTimeout = 11,
};

struct TcpFrame {
    std::uint16_t transaction;
    std::uint8_t unit;
    std::vector<std::uint8_t> pdu;
    std::size_t consumed;
};

enum class FrameError { incomplete,
                        invalid };

std::variant<TcpFrame, FrameError> decodeTcpFrame(std::span<const std::uint8_t> bytes);
std::vector<std::uint8_t> encodeTcpFrame(std::uint16_t transaction, std::uint8_t unit, std::span<const std::uint8_t> pdu);

std::variant<ModbusRequest, ModbusError> decodeRequest(std::span<const std::uint8_t> pdu);
std::vector<std::uint8_t> readResponse(const ModbusRequest& request, std::span<const std::uint8_t> values);
std::vector<std::uint8_t> writeResponse(const ModbusRequest& request);
std::vector<std::uint8_t> errorResponse(std::uint8_t function, ModbusError error);

} // namespace modbus_server
