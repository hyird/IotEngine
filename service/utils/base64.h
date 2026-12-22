#pragma once

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/binary_text_encoding.h>

namespace service::utils {

class base64_decode_error final : public std::invalid_argument {
  public:
    using std::invalid_argument::invalid_argument;
};

inline std::string decode_base64(std::string_view encoded, std::size_t limit) {
    if (encoded.empty() || encoded.size() > static_cast<std::size_t>(std::numeric_limits<int>::max()) || encoded.size() % 4) {
        throw base64_decode_error("Invalid Base64 length");
    }
    const std::size_t padding = encoded.ends_with("==") ? 2 : encoded.ends_with('=') ? 1
                                                                                     : 0;
    const auto decoded_size = encoded.size() / 4 * 3 - padding;
    if (decoded_size > limit) {
        throw base64_decode_error("Base64 output exceeds limit");
    }
    const auto content = encoded.substr(0, encoded.size() - padding);
    std::string bytes(decoded_size, '\0');
    if (!ruvia::base64_decode(encoded, std::as_writable_bytes(std::span(bytes)))) {
        if (std::ranges::any_of(content, [](char c) {
                return ruvia::base64_decode_char(c) < 0;
            })) {
            throw base64_decode_error("Invalid Base64 character");
        }
        throw base64_decode_error("Non-canonical Base64 encoding");
    }
    return bytes;
}

} // namespace service::utils
