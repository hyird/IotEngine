#include <array>
#include <iostream>
#include <stdexcept>
#include <vector>

#include "../modbus_server/modbus.protocol.h"

using namespace modbus_server;

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

int main() {
    try {
        const std::array<std::uint8_t, 5> framePdu{ 3, 0, 0, 0, 10 };
        auto tcp = encodeTcpFrame(0x1234, 1, framePdu);
        require(std::get<FrameError>(decodeTcpFrame(std::span(tcp).first(5))) == FrameError::incomplete, "partial TCP header");
        require(std::get<FrameError>(decodeTcpFrame(std::span(tcp).first(tcp.size() - 1))) == FrameError::incomplete, "partial TCP payload");
        auto joined = tcp;
        joined.insert(joined.end(), tcp.begin(), tcp.end());
        const auto frame = std::get<TcpFrame>(decodeTcpFrame(joined));
        require(frame.transaction == 0x1234 && frame.unit == 1 && frame.consumed == tcp.size() && frame.pdu == std::vector<std::uint8_t>(framePdu.begin(), framePdu.end()), "TCP framing");
        tcp[3] = 1;
        require(std::get<FrameError>(decodeTcpFrame(tcp)) == FrameError::invalid, "TCP protocol id");
        tcp[3] = 0;
        tcp[4] = 1;
        require(std::get<FrameError>(decodeTcpFrame(tcp)) == FrameError::invalid, "TCP oversized length");
        const std::array<std::uint8_t, 5> read{ 3, 0xff, 0xfe, 0, 2 };
        const auto decoded = decodeRequest(read);
        require(std::holds_alternative<ModbusRequest>(decoded), "valid read");
        const auto request = std::get<ModbusRequest>(decoded);
        require(request.address == 65534 && request.quantity == 2, "read fields");
        const std::array<std::uint8_t, 4> words{ 0x12, 0x34, 0xab, 0xcd };
        require(readResponse(request, words) == std::vector<std::uint8_t>({ 3, 4, 0x12, 0x34, 0xab, 0xcd }), "register response");
        auto overflowing = read;
        overflowing[4] = 3;
        require(std::get<ModbusError>(decodeRequest(overflowing)) == ModbusError::illegalAddress, "address overflow");
        const std::array<std::uint8_t, 8> bits{ 15, 0, 1, 0, 9, 2, 0x55, 0x01 };
        const auto bitRequest = std::get<ModbusRequest>(decodeRequest(bits));
        require(bitRequest.values == std::vector<std::uint8_t>({ 1, 0, 1, 0, 1, 0, 1, 0, 1 }), "write bits unpacking");
        require(writeResponse(bitRequest) == std::vector<std::uint8_t>({ 15, 0, 1, 0, 9 }), "multiple write response");
        auto badLength = bits;
        badLength[5] = 1;
        require(std::get<ModbusError>(decodeRequest(badLength)) == ModbusError::illegalValue, "bad byte count");
        const std::array<std::uint8_t, 5> coil{ 5, 0, 1, 0xff, 0 };
        require(writeResponse(std::get<ModbusRequest>(decodeRequest(coil))) == std::vector<std::uint8_t>(coil.begin(), coil.end()), "single coil response");
        const std::array<std::uint8_t, 5> invalidCoil{ 5, 0, 1, 0, 1 };
        require(std::get<ModbusError>(decodeRequest(invalidCoil)) == ModbusError::illegalValue, "invalid coil value");
        const std::array<std::uint8_t, 5> singleRegister{ 6, 0, 2, 0x12, 0x34 };
        require(writeResponse(std::get<ModbusRequest>(decodeRequest(singleRegister))) == std::vector<std::uint8_t>(singleRegister.begin(), singleRegister.end()), "single register response");
        const std::array<std::uint8_t, 10> registers{ 16, 0, 3, 0, 2, 4, 0x12, 0x34, 0xab, 0xcd };
        const auto multipleRegisters = std::get<ModbusRequest>(decodeRequest(registers));
        require(multipleRegisters.values == std::vector<std::uint8_t>({ 0x12, 0x34, 0xab, 0xcd }), "write registers values");
        require(writeResponse(multipleRegisters) == std::vector<std::uint8_t>({ 16, 0, 3, 0, 2 }), "write registers response");
        const ModbusRequest bitRead{ 1, 0, 9, {} };
        require(readResponse(bitRead, bitRequest.values) == std::vector<std::uint8_t>({ 1, 2, 0x55, 1 }), "read bits packing");
        const std::array<std::uint8_t, 1> unknown{ 42 };
        require(std::get<ModbusError>(decodeRequest(unknown)) == ModbusError::illegalFunction, "unknown function");
        require(errorResponse(3, ModbusError::gatewayTimeout) == std::vector<std::uint8_t>({ 0x83, 11 }), "exception response");
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
