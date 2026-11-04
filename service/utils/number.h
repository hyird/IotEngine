#pragma once

#include <charconv>
#include <cmath>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace service::utils {

inline std::optional<std::int64_t> parseInt64(std::optional<std::string_view> input) {
    if (!input || input->empty()) {
        return std::nullopt;
    }
    std::int64_t value{};
    const auto [ptr, ec] = std::from_chars(input->data(), input->data() + input->size(), value);
    if (ec != std::errc{} || ptr != input->data() + input->size()) {
        return std::nullopt;
    }
    return value;
}

inline bool decimalSyntax(std::string_view value) noexcept {
    if (value.empty()) {
        return false;
    }
    std::size_t index = 0;
    if (value[index] == '+' || value[index] == '-') {
        ++index;
    }

    bool integralDigit = false;
    while (index < value.size() && value[index] >= '0' && value[index] <= '9') {
        integralDigit = true;
        ++index;
    }

    bool fractionalDigit = false;
    if (index < value.size() && value[index] == '.') {
        ++index;
        while (index < value.size() && value[index] >= '0' && value[index] <= '9') {
            fractionalDigit = true;
            ++index;
        }
    }
    if (!integralDigit && !fractionalDigit) {
        return false;
    }

    if (index < value.size() && (value[index] == 'e' || value[index] == 'E')) {
        ++index;
        if (index < value.size() && (value[index] == '+' || value[index] == '-')) {
            ++index;
        }
        bool exponentDigit = false;
        while (index < value.size() && value[index] >= '0' && value[index] <= '9') {
            exponentDigit = true;
            ++index;
        }
        if (!exponentDigit) {
            return false;
        }
    }
    return index == value.size();
}

inline std::optional<double> decimal(std::string_view value) noexcept {
    if (value.empty() || !decimalSyntax(value)) {
        return std::nullopt;
    }

    if (value.front() == '+') {
        value.remove_prefix(1);
    }
    double result{};
    const auto [ptr, ec] = std::from_chars(value.data(), value.data() + value.size(), result);
    if (ec != std::errc{} || ptr != value.data() + value.size() || !std::isfinite(result)) {
        return std::nullopt;
    }
    return result;
}

} // namespace service::utils
