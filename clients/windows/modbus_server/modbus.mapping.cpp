#include "modbus.mapping.h"

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <limits>
#include <stdexcept>
#include <type_traits>

namespace modbus_server {
namespace {

template <typename T>
T parseNumber(std::string_view text) {
    while (!text.empty() && (text.front() == ' ' || text.front() == '\t' || text.front() == '\r' || text.front() == '\n')) {
        text.remove_prefix(1);
    }
    while (!text.empty() && (text.back() == ' ' || text.back() == '\t' || text.back() == '\r' || text.back() == '\n')) {
        text.remove_suffix(1);
    }
    if (text.size() >= 2 && text.front() == '+' && text[1] != '+' && text[1] != '-') {
        text.remove_prefix(1);
    }
    if constexpr (std::is_integral_v<T>) {
        if (const auto dot = text.find('.'); dot != std::string_view::npos) {
            const auto fractional = text.substr(dot + 1);
            if (dot == 0 || fractional.empty() || !std::ranges::all_of(fractional, [](char c) { return c == '0'; })) {
                throw std::invalid_argument("invalid point value");
            }
            text = text.substr(0, dot);
            if (text == "-") {
                throw std::invalid_argument("invalid point value");
            }
        }
        if (text == "-0") {
            text = "0";
        }
    }
    T value{};
    const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
    if (text.empty() || result.ec != std::errc{} || result.ptr != text.data() + text.size()) {
        throw std::invalid_argument("invalid point value");
    }
    if constexpr (std::is_floating_point_v<T>) {
        if (!std::isfinite(value)) {
            throw std::invalid_argument("non-finite point value");
        }
    }
    return value;
}

template <typename T>
std::string formatNumber(T value) {
    if constexpr (std::is_floating_point_v<T>) {
        if (value == T{ 0 }) {
            return "0";
        }
        const auto magnitude = std::fabs(static_cast<double>(value));
        if (magnitude >= 1e-8 && magnitude < 1e15) {
            std::array<char, 256> fixed{};
            const auto result = std::to_chars(fixed.data(), fixed.data() + fixed.size(), value, std::chars_format::fixed);
            if (result.ec == std::errc{}) {
                std::string text(fixed.data(), result.ptr);
                if (text.find('.') != std::string::npos) {
                    while (!text.empty() && text.back() == '0') {
                        text.pop_back();
                    }
                    if (!text.empty() && text.back() == '.') {
                        text.pop_back();
                    }
                }
                if (text == "-0") {
                    return "0";
                }
                return text;
            }
        }
    }
    std::array<char, 128> output{};
    const auto result = std::to_chars(output.data(), output.data() + output.size(), value);
    if (result.ec != std::errc{}) {
        throw std::invalid_argument("point value formatting failed");
    }
    return { output.data(), result.ptr };
}

template <typename T>
std::vector<std::uint8_t> numberBytes(T value) {
    using Bits = std::conditional_t<sizeof(T) == 2, std::uint16_t, std::conditional_t<sizeof(T) == 4, std::uint32_t, std::uint64_t>>;
    const auto bits = std::bit_cast<Bits>(value);
    std::vector<std::uint8_t> result(sizeof(T));
    for (std::size_t i = 0; i < sizeof(T); ++i) {
        result[i] = static_cast<std::uint8_t>(bits >> (8U * (sizeof(T) - i - 1)));
    }
    return result;
}

template <typename T>
T bytesNumber(std::span<const std::uint8_t> bytes) {
    using Bits = std::conditional_t<sizeof(T) == 2, std::uint16_t, std::conditional_t<sizeof(T) == 4, std::uint32_t, std::uint64_t>>;
    if (bytes.size() != sizeof(T)) {
        throw std::invalid_argument("invalid register width");
    }
    Bits bits = 0;
    for (const auto byte : bytes) {
        bits = static_cast<Bits>((bits << 8U) | byte);
    }
    const auto value = std::bit_cast<T>(bits);
    if constexpr (std::is_floating_point_v<T>) {
        if (!std::isfinite(value)) {
            throw std::invalid_argument("non-finite register value");
        }
    }
    return value;
}

} // namespace

std::uint16_t valueWidth(ValueType type) {
    switch (type) {
        case ValueType::boolean:
        case ValueType::int16:
        case ValueType::uint16:
            return 1;
        case ValueType::int32:
        case ValueType::uint32:
        case ValueType::float32:
            return 2;
        case ValueType::int64:
        case ValueType::uint64:
        case ValueType::float64:
            return 4;
    }
    throw std::invalid_argument("invalid point type");
}

void validateMappings(std::span<const PointMapping> mappings) {
    struct Interval {
        RegisterArea area;
        std::uint32_t start;
        std::uint32_t end;
        bool readable;
    };

    std::vector<Interval> intervals;
    intervals.reserve(mappings.size());
    for (const auto& point : mappings) {
        if (point.area != RegisterArea::coil && point.area != RegisterArea::discreteInput &&
            point.area != RegisterArea::holding && point.area != RegisterArea::input) {
            throw std::invalid_argument("invalid register area");
        }
        const bool bits = point.area == RegisterArea::coil || point.area == RegisterArea::discreteInput;
        if (point.elementId.empty() || bits != (point.type == ValueType::boolean) ||
            (point.writable && point.area != RegisterArea::coil && point.area != RegisterArea::holding)) {
            throw std::invalid_argument("invalid point mapping");
        }
        if (!point.readable && !point.writable) {
            throw std::invalid_argument("只写映射必须允许写入");
        }
        const auto end = static_cast<std::uint32_t>(point.address) + valueWidth(point.type);
        if (end > 65536U) {
            throw std::invalid_argument("mapping exceeds Modbus address space");
        }
        intervals.push_back({ point.area, point.address, end, point.readable });
    }
    std::ranges::sort(intervals, [](const Interval& left, const Interval& right) {
        return left.area == right.area ? left.start < right.start : left.area < right.area;
    });
    for (std::size_t i = 1; i < intervals.size(); ++i) {
        const auto& previous = intervals[i - 1];
        const auto& current = intervals[i];
        if (current.area != previous.area) {
            continue;
        }
        if (current.start < previous.end) {
            throw std::invalid_argument("overlapping point mappings");
        }
        if (!previous.readable && current.readable) {
            throw std::invalid_argument("同一寄存器区的只写命令地址必须排在所有可读地址之后");
        }
    }
}

std::vector<std::uint8_t> encodeValue(ValueType type, std::string_view text) {
    switch (type) {
        case ValueType::boolean:
            while (!text.empty() && (text.front() == ' ' || text.front() == '\t' || text.front() == '\r' || text.front() == '\n')) {
                text.remove_prefix(1);
            }
            while (!text.empty() && (text.back() == ' ' || text.back() == '\t' || text.back() == '\r' || text.back() == '\n')) {
                text.remove_suffix(1);
            }
            if (text == "true" || text == "1" || text == "1.0") {
                return { 1 };
            }
            if (text == "false" || text == "0" || text == "0.0") {
                return { 0 };
            }
            throw std::invalid_argument("invalid boolean value");
        case ValueType::int16:
            return numberBytes(parseNumber<std::int16_t>(text));
        case ValueType::uint16:
            return numberBytes(parseNumber<std::uint16_t>(text));
        case ValueType::int32:
            return numberBytes(parseNumber<std::int32_t>(text));
        case ValueType::uint32:
            return numberBytes(parseNumber<std::uint32_t>(text));
        case ValueType::float32:
            return numberBytes(parseNumber<float>(text));
        case ValueType::int64:
            return numberBytes(parseNumber<std::int64_t>(text));
        case ValueType::uint64:
            return numberBytes(parseNumber<std::uint64_t>(text));
        case ValueType::float64:
            return numberBytes(parseNumber<double>(text));
    }
    throw std::invalid_argument("invalid point type");
}

std::string decodeValue(ValueType type, std::span<const std::uint8_t> bytes) {
    switch (type) {
        case ValueType::boolean:
            if (bytes.size() != 1 || bytes[0] > 1) {
                throw std::invalid_argument("invalid bit value");
            }
            return bytes[0] ? "1" : "0";
        case ValueType::int16:
            return formatNumber(bytesNumber<std::int16_t>(bytes));
        case ValueType::uint16:
            return formatNumber(bytesNumber<std::uint16_t>(bytes));
        case ValueType::int32:
            return formatNumber(bytesNumber<std::int32_t>(bytes));
        case ValueType::uint32:
            return formatNumber(bytesNumber<std::uint32_t>(bytes));
        case ValueType::float32:
            return formatNumber(bytesNumber<float>(bytes));
        case ValueType::int64:
            return formatNumber(bytesNumber<std::int64_t>(bytes));
        case ValueType::uint64:
            return formatNumber(bytesNumber<std::uint64_t>(bytes));
        case ValueType::float64:
            return formatNumber(bytesNumber<double>(bytes));
    }
    throw std::invalid_argument("invalid point type");
}

} // namespace modbus_server
