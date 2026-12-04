#pragma once

#include <ruvia/binary_text_encoding.h>
#include <ruvia/crypto.h>
#include <stdexcept>
#include <string>
#include <string_view>

namespace service::utils {

inline std::string sha256Hex(std::string_view input) {
    ruvia::sha256_digest digest;
    if (!ruvia::compute_sha256(ruvia::as_bytes(input), digest))
        throw std::runtime_error("sha256 failed");
    return ruvia::encode_lower_hex(digest);
}

inline std::string hmacSha256Hex(std::string_view secret, std::string_view input) {
    ruvia::sha256_digest digest;
    if (!ruvia::compute_hmac(ruvia::hmac_digest::sha256, secret, input, digest))
        throw std::runtime_error("hmac-sha256 failed");
    return ruvia::encode_lower_hex(digest);
}

} // namespace service::utils
