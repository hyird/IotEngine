#include "modbus.protocol.h"

#include <stdexcept>

namespace modbus_server {
namespace {

std::uint16_t readWord(std::span<const std::uint8_t> bytes, std::size_t offset) {
    return static_cast<std::uint16_t>((static_cast<std::uint16_t>(bytes[offset]) << 8U) | bytes[offset + 1]);
}

void appendWord(std::vector<std::uint8_t>& bytes, std::uint16_t value) {
    bytes.push_back(static_cast<std::uint8_t>(value >> 8U));
    bytes.push_back(static_cast<std::uint8_t>(value));
}

} // namespace

std::variant<TcpFrame, FrameError> decodeTcpFrame(std::span<const std::uint8_t> bytes) {
    if (bytes.size() < 6) {
        return FrameError::incomplete;
    }
    const auto length = readWord(bytes, 4);
    if (readWord(bytes, 2) != 0 || length < 2 || length > 254) {
        return FrameError::invalid;
    }
    const std::size_t frameSize = 6U + length;
    if (bytes.size() < frameSize) {
        return FrameError::incomplete;
    }
    return TcpFrame{ readWord(bytes, 0), bytes[6], { bytes.begin() + 7, bytes.begin() + frameSize }, frameSize };
}

std::vector<std::uint8_t> encodeTcpFrame(std::uint16_t transaction, std::uint8_t unit, std::span<const std::uint8_t> pdu) {
    if (pdu.empty() || pdu.size() > 253) {
        throw std::invalid_argument("invalid Modbus TCP PDU length");
    }
    std::vector<std::uint8_t> result;
    result.reserve(7 + pdu.size());
    appendWord(result, transaction);
    appendWord(result, 0);
    appendWord(result, static_cast<std::uint16_t>(pdu.size() + 1));
    result.push_back(unit);
    result.insert(result.end(), pdu.begin(), pdu.end());
    return result;
}

std::variant<ModbusRequest, ModbusError> decodeRequest(std::span<const std::uint8_t> pdu) {
    if (pdu.empty()) {
        return ModbusError::illegalValue;
    }
    const auto function = pdu[0];
    if (function < 1 || (function > 6 && function != 15 && function != 16)) {
        return ModbusError::illegalFunction;
    }
    if (pdu.size() < 5) {
        return ModbusError::illegalValue;
    }
    ModbusRequest request{ function, readWord(pdu, 1), 1, {} };
    const auto argument = readWord(pdu, 3);
    if (function <= 4) {
        if (pdu.size() != 5 || argument == 0 || argument > (function <= 2 ? 2000 : 125)) {
            return ModbusError::illegalValue;
        }
        request.quantity = argument;
    } else if (function == 5) {
        if (pdu.size() != 5 || (argument != 0 && argument != 0xff00)) {
            return ModbusError::illegalValue;
        }
        request.values.push_back(argument == 0xff00 ? 1 : 0);
    } else if (function == 6) {
        if (pdu.size() != 5) {
            return ModbusError::illegalValue;
        }
        request.values.assign(pdu.begin() + 3, pdu.end());
    } else {
        if (pdu.size() < 6 || argument == 0 || argument > (function == 15 ? 1968 : 123)) {
            return ModbusError::illegalValue;
        }
        request.quantity = argument;
        const auto expected = function == 15 ? (argument + 7U) / 8U : argument * 2U;
        if (pdu[5] != expected || pdu.size() != 6U + expected) {
            return ModbusError::illegalValue;
        }
        if (function == 15) {
            request.values.reserve(argument);
            for (std::size_t i = 0; i < argument; ++i) {
                request.values.push_back((pdu[6 + i / 8] >> (i % 8)) & 1U);
            }
        } else {
            request.values.assign(pdu.begin() + 6, pdu.end());
        }
    }
    if (static_cast<std::uint32_t>(request.address) + request.quantity > 65536U) {
        return ModbusError::illegalAddress;
    }
    return request;
}

std::vector<std::uint8_t> readResponse(const ModbusRequest& request, std::span<const std::uint8_t> values) {
    if (request.function < 1 || request.function > 4 || request.quantity == 0 ||
        request.quantity > (request.function <= 2 ? 2000 : 125) ||
        values.size() != (request.function <= 2 ? request.quantity : request.quantity * 2U)) {
        throw std::invalid_argument("invalid Modbus read response");
    }
    std::vector<std::uint8_t> result{ request.function };
    if (request.function <= 2) {
        result.resize(2 + (request.quantity + 7U) / 8U, 0);
        result[1] = static_cast<std::uint8_t>(result.size() - 2);
        for (std::size_t i = 0; i < values.size(); ++i) {
            if (values[i] > 1) {
                throw std::invalid_argument("invalid Modbus bit value");
            }
            result[2 + i / 8] |= static_cast<std::uint8_t>(values[i] << (i % 8));
        }
    } else {
        result.push_back(static_cast<std::uint8_t>(values.size()));
        result.insert(result.end(), values.begin(), values.end());
    }
    return result;
}

std::vector<std::uint8_t> writeResponse(const ModbusRequest& request) {
    if ((request.function != 5 && request.function != 6 && request.function != 15 && request.function != 16) ||
        (request.function == 5 && (request.values.size() != 1 || request.values[0] > 1)) ||
        (request.function == 6 && request.values.size() != 2)) {
        throw std::invalid_argument("invalid Modbus write response");
    }
    std::vector<std::uint8_t> result{ request.function };
    appendWord(result, request.address);
    if (request.function == 5) {
        appendWord(result, request.values[0] ? 0xff00 : 0);
    } else if (request.function == 6) {
        result.insert(result.end(), request.values.begin(), request.values.end());
    } else {
        appendWord(result, request.quantity);
    }
    return result;
}

std::vector<std::uint8_t> errorResponse(std::uint8_t function, ModbusError error) {
    return { static_cast<std::uint8_t>(function | 0x80U), static_cast<std::uint8_t>(error) };
}

} // namespace modbus_server
