#include <array>
#include <iostream>
#include <stdexcept>

#include "../modbus_server/modbus.mapping.h"

using namespace modbus_server;

void require(bool value, const char* message) {
    if (!value) {
        throw std::runtime_error(message);
    }
}

template <typename Operation>
void requireInvalid(Operation operation, const char* message) {
    try {
        operation();
    } catch (const std::invalid_argument&) {
        return;
    }
    throw std::runtime_error(message);
}

int main() {
    try {
        require(encodeValue(ValueType::int16, "-2") == std::vector<std::uint8_t>({ 0xff, 0xfe }), "signed integer byte order");
        require(encodeValue(ValueType::float32, "1.0") == std::vector<std::uint8_t>({ 0x3f, 0x80, 0, 0 }), "float encoding");
        const auto large = encodeValue(ValueType::uint64, "18446744073709551615");
        require(decodeValue(ValueType::uint64, large) == "18446744073709551615", "uint64 precision");
        const auto minimum = encodeValue(ValueType::int64, "-9223372036854775808");
        require(decodeValue(ValueType::int64, minimum) == "-9223372036854775808", "int64 precision");
        require(decodeValue(ValueType::boolean, encodeValue(ValueType::boolean, "true")) == "true", "boolean roundtrip");
        requireInvalid([] {
            (void)encodeValue(ValueType::int16, "32768");
        },
                       "integer overflow must fail");
        requireInvalid([] {
            (void)encodeValue(ValueType::float64, "nan");
        },
                       "nonfinite value must fail");
        requireInvalid([] {
            (void)decodeValue(ValueType::float32, std::array<std::uint8_t, 4>{ 0x7f, 0x80, 0, 0 });
        },
                       "nonfinite register must fail");
        std::array<PointMapping, 3> points{
            PointMapping{ "device", "a", RegisterArea::holding, 0, ValueType::float32, true },
            PointMapping{ "device", "b", RegisterArea::holding, 2, ValueType::uint16, true },
            PointMapping{ "device", "c", RegisterArea::coil, 0, ValueType::boolean, true },
        };
        validateMappings(points);
        points[1].address = 1;
        requireInvalid([&] {
            validateMappings(points);
        },
                       "overlap must fail");
        points[1].address = 65535;
        points[1].type = ValueType::float32;
        requireInvalid([&] {
            validateMappings(points);
        },
                       "address overflow must fail");
        points[1].address = 2;
        points[1].type = ValueType::uint16;
        points[2].area = RegisterArea::discreteInput;
        requireInvalid([&] {
            validateMappings(points);
        },
                       "read-only area must reject writes");
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
