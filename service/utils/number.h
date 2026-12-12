#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/decimal_text.h>

namespace service::utils {

inline std::optional<std::int64_t> parseInt64(std::optional<std::string_view> input) {
    return input ? ruvia::parse_integer<std::int64_t>(*input) : std::nullopt;
}

inline std::optional<double> decimal(std::string_view value) noexcept {
    if (value.starts_with('+')) {
        value.remove_prefix(1);
        if (value.starts_with('-')) {
            return std::nullopt;
        }
    }
    return ruvia::parse_finite_float<double>(value);
}

} // namespace service::utils
