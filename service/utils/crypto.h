#pragma once

#include <optional>
#include <string>
#include <string_view>

namespace service::utils {

[[nodiscard]] std::string sha256Hex(std::string_view input);

[[nodiscard]] std::string hmacSha256Hex(std::string_view secret, std::string_view input);

// Encrypts a secret using HKDF-SHA256 + AES-256-GCM bound to `contextAad`.
[[nodiscard]] std::string encryptSecret(
    std::string_view masterKey,
    std::string_view contextAad,
    std::string_view plaintext
);

// Decrypts an AEAD-protected secret; returns nullopt on malformed input or tag/AAD mismatch.
[[nodiscard]] std::optional<std::string> decryptSecret(
    std::string_view masterKey,
    std::string_view contextAad,
    std::string_view encoded
);

} // namespace service::utils
