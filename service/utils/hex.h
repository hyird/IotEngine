#pragma once

#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include <ruvia/binary_text_encoding.h>

namespace service::utils {

inline std::vector<std::uint8_t> fromHex(std::string_view value) {
    if (value.size() % 2 != 0) {
        return {};
    }
    std::vector<std::uint8_t> result(value.size() / 2);
    if (!ruvia::decode_hex(value, std::as_writable_bytes(std::span(result)))) {
        return {};
    }
    return result;
}

} // namespace service::utils
