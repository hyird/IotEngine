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
        require(decodeValue(ValueType::boolean, encodeValue(ValueType::boolean, "true")) == "1", "boolean true normalizes to 1");
        require(decodeValue(ValueType::boolean, encodeValue(ValueType::boolean, "false")) == "0", "boolean false normalizes to 0");
        require(decodeValue(ValueType::boolean, encodeValue(ValueType::boolean, "1")) == "1", "boolean 1 roundtrip");
        require(decodeValue(ValueType::boolean, encodeValue(ValueType::boolean, "0")) == "0", "boolean 0 roundtrip");
        require(decodeValue(ValueType::boolean, encodeValue(ValueType::boolean, " 1.0 ")) == "1", "boolean decimal 1.0");
        require(decodeValue(ValueType::boolean, encodeValue(ValueType::boolean, "\t0.0\n")) == "0", "boolean decimal 0.0");
        require(encodeValue(ValueType::int16, " 12.00 ") == encodeValue(ValueType::int16, "12"), "integral decimal telemetry");
        require(encodeValue(ValueType::uint16, "+42") == encodeValue(ValueType::uint16, "42"), "leading plus integer");
        require(encodeValue(ValueType::uint16, "-0.0") == encodeValue(ValueType::uint16, "0"), "negative zero integer");
        require(encodeValue(ValueType::uint16, "-0") == encodeValue(ValueType::uint16, "0"), "bare negative zero unsigned integer");
        requireInvalid([] {
            (void)encodeValue(ValueType::int16, "12.5");
        },
                       "fractional decimal must fail for integer target");
        const auto smallFloat = encodeValue(ValueType::float64, "0.00001");
        require(decodeValue(ValueType::float64, smallFloat) == "0.00001", "float64 fixed formatting avoids scientific notation");
        require(decodeValue(ValueType::float32, std::array<std::uint8_t, 4>{ 0x80, 0x00, 0x00, 0x00 }) == "0", "negative zero float normalizes to 0");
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
            PointMapping{ "a", RegisterArea::holding, 0, ValueType::float64, true },
            PointMapping{ "b", RegisterArea::holding, 4, ValueType::uint16, true },
            PointMapping{ "c", RegisterArea::coil, 0, ValueType::boolean, true },
        };
        validateMappings(points);
        points[1].address = 3;
        requireInvalid([&] {
            validateMappings(points);
        },
                       "FLOAT64 must not overlap its fourth register");
        points[1].address = 65532;
        points[1].type = ValueType::float64;
        validateMappings(points);
        points[1].address = 65533;
        requireInvalid([&] {
            validateMappings(points);
        },
                       "FLOAT64 must not cross register 65535");
        points[1].address = 4;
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
