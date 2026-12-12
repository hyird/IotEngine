#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/crypto.h>

namespace service::utils {

inline std::string sha256Hex(std::string_view input) {
    ruvia::sha256_digest digest;
    if (!ruvia::compute_sha256(ruvia::as_bytes(input), digest)) {
        throw std::runtime_error("sha256 failed");
    }
    return ruvia::encode_lower_hex(digest);
}

inline std::string hmacSha256Hex(std::string_view secret, std::string_view input) {
    ruvia::sha256_digest digest;
    if (!ruvia::compute_hmac(ruvia::hmac_digest::sha256, secret, input, digest)) {
        throw std::runtime_error("hmac-sha256 failed");
    }
    return ruvia::encode_lower_hex(digest);
}

namespace detail {

inline constexpr std::size_t kAeadKeyBytes = 32;
inline constexpr std::size_t kAeadNonceBytes = 12;
inline constexpr std::size_t kAeadTagBytes = 16;
inline constexpr std::size_t kMaxAeadPlaintextBytes = 16U * 1024U * 1024U;
inline constexpr std::string_view kAeadPrefix = "v1:";
inline constexpr std::string_view kHkdfSalt = "iot-engine:aead:v1";

[[nodiscard]] inline std::array<std::uint8_t, kAeadKeyBytes> deriveAeadKey(
    std::string_view masterKey,
    std::string_view contextAad
) {
    if (masterKey.size() < kAeadKeyBytes) {
        throw std::invalid_argument("AEAD master key must contain at least 32 bytes");
    }
    if (contextAad.size() > kMaxAeadPlaintextBytes) {
        throw std::invalid_argument("AEAD context AAD exceeds maximum size");
    }
    using PkeyCtxPtr = std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)>;
    PkeyCtxPtr ctx(EVP_PKEY_CTX_new_id(EVP_PKEY_HKDF, nullptr), &EVP_PKEY_CTX_free);
    if (!ctx) {
        throw std::runtime_error("failed to allocate HKDF context");
    }
    if (EVP_PKEY_derive_init(ctx.get()) <= 0 ||
        EVP_PKEY_CTX_set_hkdf_md(ctx.get(), EVP_sha256()) <= 0 ||
        EVP_PKEY_CTX_set1_hkdf_salt(
            ctx.get(),
            reinterpret_cast<const unsigned char*>(kHkdfSalt.data()),
            static_cast<int>(kHkdfSalt.size())
        ) <= 0 ||
        EVP_PKEY_CTX_set1_hkdf_key(
            ctx.get(),
            reinterpret_cast<const unsigned char*>(masterKey.data()),
            static_cast<int>(masterKey.size())
        ) <= 0) {
        throw std::runtime_error("failed to configure HKDF context");
    }
    if (!contextAad.empty() &&
        EVP_PKEY_CTX_add1_hkdf_info(
            ctx.get(),
            reinterpret_cast<const unsigned char*>(contextAad.data()),
            static_cast<int>(contextAad.size())
        ) <= 0) {
        throw std::runtime_error("failed to bind HKDF info");
    }
    std::array<std::uint8_t, kAeadKeyBytes> derived{};
    std::size_t outLen = derived.size();
    if (EVP_PKEY_derive(ctx.get(), derived.data(), &outLen) <= 0 || outLen != derived.size()) {
        throw std::runtime_error("HKDF key derivation failed");
    }
    return derived;
}

} // namespace detail

// Encrypts a secret using HKDF-SHA256 + AES-256-GCM bound to `contextAad`.
[[nodiscard]] inline std::string encryptSecret(
    std::string_view masterKey,
    std::string_view contextAad,
    std::string_view plaintext
) {
    if (plaintext.size() > detail::kMaxAeadPlaintextBytes) {
        throw std::invalid_argument("plaintext exceeds AEAD size limit");
    }
    const auto key = detail::deriveAeadKey(masterKey, contextAad);
    std::array<std::uint8_t, detail::kAeadNonceBytes> nonce{};
    if (!ruvia::fill_random_bytes(ruvia::as_mutable_bytes(std::span<std::uint8_t>(nonce)))) {
        throw std::runtime_error("failed to generate random nonce");
    }

    using CipherCtxPtr = std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)>;
    CipherCtxPtr ctx(EVP_CIPHER_CTX_new(), &EVP_CIPHER_CTX_free);
    if (!ctx) {
        throw std::runtime_error("failed to allocate AES-GCM context");
    }
    if (EVP_EncryptInit_ex(ctx.get(), EVP_aes_256_gcm(), nullptr, nullptr, nullptr) != 1 ||
        EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_GCM_SET_IVLEN, static_cast<int>(nonce.size()), nullptr) != 1 ||
        EVP_EncryptInit_ex(ctx.get(), nullptr, nullptr, key.data(), nonce.data()) != 1) {
        throw std::runtime_error("failed to initialize AES-256-GCM encryption");
    }
    if (!contextAad.empty()) {
        int aadWritten = 0;
        if (EVP_EncryptUpdate(
                ctx.get(),
                nullptr,
                &aadWritten,
                reinterpret_cast<const unsigned char*>(contextAad.data()),
                static_cast<int>(contextAad.size())
            ) != 1) {
            throw std::runtime_error("failed to authenticate AES-256-GCM AAD");
        }
    }

    std::vector<std::uint8_t> payload(detail::kAeadNonceBytes + plaintext.size() + detail::kAeadTagBytes);
    std::copy(nonce.begin(), nonce.end(), payload.begin());

    int cipherWritten = 0;
    if (!plaintext.empty()) {
        if (EVP_EncryptUpdate(
                ctx.get(),
                payload.data() + detail::kAeadNonceBytes,
                &cipherWritten,
                reinterpret_cast<const unsigned char*>(plaintext.data()),
                static_cast<int>(plaintext.size())
            ) != 1) {
            throw std::runtime_error("AES-256-GCM encryption failed");
        }
    }
    int finalLen = 0;
    if (EVP_EncryptFinal_ex(ctx.get(), payload.data() + detail::kAeadNonceBytes + cipherWritten, &finalLen) != 1) {
        throw std::runtime_error("AES-256-GCM finalization failed");
    }
    const auto totalCipher = static_cast<std::size_t>(cipherWritten + finalLen);
    if (EVP_CIPHER_CTX_ctrl(
            ctx.get(),
            EVP_CTRL_GCM_GET_TAG,
            static_cast<int>(detail::kAeadTagBytes),
            payload.data() + detail::kAeadNonceBytes + totalCipher
        ) != 1) {
        throw std::runtime_error("failed to read AES-256-GCM tag");
    }
    payload.resize(detail::kAeadNonceBytes + totalCipher + detail::kAeadTagBytes);

    std::string out(detail::kAeadPrefix);
    out.append(ruvia::base64_encode(ruvia::as_bytes(std::span<const std::uint8_t>(payload))));
    return out;
}

// Decrypts an AEAD-protected secret; returns nullopt on malformed input or tag/AAD mismatch.
[[nodiscard]] inline std::optional<std::string> decryptSecret(
    std::string_view masterKey,
    std::string_view contextAad,
    std::string_view encoded
) {
    const auto key = detail::deriveAeadKey(masterKey, contextAad);
    if (!encoded.starts_with(detail::kAeadPrefix)) {
        return std::nullopt;
    }
    const auto body = encoded.substr(detail::kAeadPrefix.size());
    const auto maxDecoded = ruvia::base64_decoded_size_bound(body.size());
    if (body.empty() || maxDecoded > detail::kAeadNonceBytes + detail::kMaxAeadPlaintextBytes + detail::kAeadTagBytes) {
        return std::nullopt;
    }
    std::vector<std::uint8_t> payload(maxDecoded);
    const auto decodedLen = ruvia::base64_decode(
        body,
        ruvia::as_mutable_bytes(std::span<std::uint8_t>(payload)),
        ruvia::base64_decode_charset::standard,
        ruvia::base64_decode_padding::required
    );
    if (!decodedLen || *decodedLen < detail::kAeadNonceBytes + detail::kAeadTagBytes) {
        return std::nullopt;
    }

    const std::size_t cipherLen = *decodedLen - detail::kAeadNonceBytes - detail::kAeadTagBytes;
    const auto* noncePtr = payload.data();
    const auto* cipherPtr = payload.data() + detail::kAeadNonceBytes;
    std::array<std::uint8_t, detail::kAeadTagBytes> expectedTag{};
    std::copy_n(cipherPtr + cipherLen, detail::kAeadTagBytes, expectedTag.begin());

    using CipherCtxPtr = std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)>;
    CipherCtxPtr ctx(EVP_CIPHER_CTX_new(), &EVP_CIPHER_CTX_free);
    if (!ctx) {
        return std::nullopt;
    }
    if (EVP_DecryptInit_ex(ctx.get(), EVP_aes_256_gcm(), nullptr, nullptr, nullptr) != 1 ||
        EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_GCM_SET_IVLEN, static_cast<int>(detail::kAeadNonceBytes), nullptr) != 1 ||
        EVP_DecryptInit_ex(ctx.get(), nullptr, nullptr, key.data(), noncePtr) != 1) {
        return std::nullopt;
    }
    if (!contextAad.empty()) {
        int aadWritten = 0;
        if (EVP_DecryptUpdate(
                ctx.get(),
                nullptr,
                &aadWritten,
                reinterpret_cast<const unsigned char*>(contextAad.data()),
                static_cast<int>(contextAad.size())
            ) != 1) {
            return std::nullopt;
        }
    }

    std::string plaintext(cipherLen, '\0');
    int plainWritten = 0;
    if (cipherLen > 0) {
        if (EVP_DecryptUpdate(
                ctx.get(),
                reinterpret_cast<unsigned char*>(plaintext.data()),
                &plainWritten,
                cipherPtr,
                static_cast<int>(cipherLen)
            ) != 1) {
            return std::nullopt;
        }
    }
    if (EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_GCM_SET_TAG, static_cast<int>(expectedTag.size()), expectedTag.data()) != 1) {
        return std::nullopt;
    }
    std::array<unsigned char, 16> finalScratch{};
    int finalLen = 0;
    if (EVP_DecryptFinal_ex(ctx.get(), finalScratch.data(), &finalLen) <= 0) {
        return std::nullopt;
    }
    if (finalLen > 0) {
        plaintext.append(reinterpret_cast<const char*>(finalScratch.data()), static_cast<std::size_t>(finalLen));
    } else {
        plaintext.resize(static_cast<std::size_t>(plainWritten));
    }
    return plaintext;
}

} // namespace service::utils
