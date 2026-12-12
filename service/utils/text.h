#pragma once

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/decimal_text.h>

namespace service::utils {

inline std::string trim(std::string_view input) {
    while (!input.empty() && std::isspace(static_cast<unsigned char>(input.front()))) {
        input.remove_prefix(1);
    }
    while (!input.empty() && std::isspace(static_cast<unsigned char>(input.back()))) {
        input.remove_suffix(1);
    }
    return std::string(input);
}

inline std::string sanitize(std::string_view value, std::size_t maximum = 1000) {
    std::string output;
    output.reserve(std::min(maximum, value.size()));
    for (const auto ch : value) {
        if (output.size() == maximum) {
            break;
        }
        output.push_back(ch == '\n' || ch == '\r' ? ' ' : ch);
    }
    return trim(output);
}

[[nodiscard]] inline std::string escapeLikePattern(std::string_view value, char escapeChar = '\\') {
    std::string output;
    output.reserve(value.size());
    for (const char ch : value) {
        if (ch == escapeChar || ch == '%' || ch == '_') {
            output.push_back(escapeChar);
        }
        output.push_back(ch);
    }
    return output;
}

[[nodiscard]] inline std::chrono::seconds parsePositiveDuration(std::string_view value, std::string_view name) {
    const auto invalid = [name]() -> std::invalid_argument {
        return std::invalid_argument(std::string(name) + " must be a positive duration");
    };
    if (value.empty()) {
        throw invalid();
    }
    std::int64_t multiplier = 1;
    bool hasSuffix = false;
    const char suffix = value.back();
    if (suffix == 's') {
        hasSuffix = true;
    } else if (suffix == 'm') {
        multiplier = 60;
        hasSuffix = true;
    } else if (suffix == 'h') {
        multiplier = 3600;
        hasSuffix = true;
    } else if (suffix == 'd') {
        multiplier = 86400;
        hasSuffix = true;
    } else if (suffix < '0' || suffix > '9') {
        throw invalid();
    }
    const auto number = hasSuffix ? value.substr(0, value.size() - 1) : value;
    const auto amount = ruvia::parse_integer<std::int64_t>(number);
    if (!amount || *amount <= 0 || *amount > (std::numeric_limits<std::int64_t>::max)() / multiplier) {
        throw invalid();
    }
    return std::chrono::seconds(*amount * multiplier);
}

} // namespace service::utils
