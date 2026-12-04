#pragma once

#include <array>
#include <ruvia/blocking_pool.h>
#include <charconv>
#include <ruvia/binary_text_encoding.h>
#include <ruvia/crypto.h>
#include <openssl/evp.h>
#include <span>
#include <stdexcept>
#include <ruvia/stop_token.h>
#include <string>
#include <string_view>
#include <ruvia/task.h>
#include <vector>
#include <ruvia/worker_ref.h>

namespace service::utils::password_detail {

inline std::vector<unsigned char> hexDecode(std::string_view value) {
    if (value.size() % 2 != 0) {
        return {};
    }
    std::vector<unsigned char> result(value.size() / 2);
    if (!ruvia::decode_hex(value, std::as_writable_bytes(std::span(result)))) {
        return {};
    }
    return result;
}

inline bool derive(std::string_view plain, const unsigned char* salt, std::size_t saltSize, int iterations, unsigned char* output, std::size_t outputSize) {
    return PKCS5_PBKDF2_HMAC(plain.data(), static_cast<int>(plain.size()), salt, static_cast<int>(saltSize), iterations, EVP_sha256(), static_cast<int>(outputSize), output) == 1;
}

} // namespace service::utils::password_detail

namespace service::utils {

inline std::string hashPassword(std::string_view plain) {
    constexpr int iterations = 210000;
    std::array<unsigned char, 16> salt{};
    std::array<unsigned char, 32> key{};
    if (!ruvia::fill_random_bytes(std::as_writable_bytes(std::span(salt))) ||
        !password_detail::derive(plain, salt.data(), salt.size(), iterations, key.data(), key.size())) {
        throw std::runtime_error("password hashing failed");
    }
    return "pbkdf2_sha256$" + std::to_string(iterations) + "$" +
        ruvia::encode_lower_hex(std::as_bytes(std::span(salt))) + "$" +
        ruvia::encode_lower_hex(std::as_bytes(std::span(key)));
}

inline bool comparePassword(std::string_view plain, std::string_view encoded) {
    constexpr std::string_view prefix = "pbkdf2_sha256$";
    if (!encoded.starts_with(prefix)) {
        return false;
    }
    auto rest = encoded.substr(prefix.size());
    const auto first = rest.find('$');
    const auto second = first == std::string_view::npos ? first : rest.find('$', first + 1);
    if (first == std::string_view::npos || second == std::string_view::npos) {
        return false;
    }

    int iterations{};
    const auto iterationText = rest.substr(0, first);
    const auto [ptr, ec] = std::from_chars(iterationText.data(), iterationText.data() + iterationText.size(), iterations);
    if (ec != std::errc{} || ptr != iterationText.data() + iterationText.size() ||
        iterations <= 0) {
        return false;
    }

    const auto salt = password_detail::hexDecode(rest.substr(first + 1, second - first - 1));
    const auto expected = password_detail::hexDecode(rest.substr(second + 1));
    if (salt.empty() || expected.empty()) {
        return false;
    }
    std::vector<unsigned char> actual(expected.size());
    if (!password_detail::derive(plain, salt.data(), salt.size(), iterations, actual.data(), actual.size())) {
        return false;
    }
    return ruvia::constant_time_bytes_equal(std::as_bytes(std::span(actual)), std::as_bytes(std::span(expected)));
}

inline ruvia::task<std::string> hashPasswordAsync(const ruvia::worker_ref& worker, std::string plain, ruvia::stop_token stop = {}) {
    auto result = co_await ruvia::run_blocking_joined(
        worker,
        [plain = std::move(plain)]() -> std::string {
            return hashPassword(plain);
        },
        { .stop_token_ = std::move(stop) }
    );
    co_return std::move(result).take_value();
}

inline ruvia::task<bool> comparePasswordAsync(const ruvia::worker_ref& worker, std::string plain, std::string encoded, ruvia::stop_token stop = {}) {
    auto result = co_await ruvia::run_blocking_joined(
        worker,
        [plain = std::move(plain), encoded = std::move(encoded)]() -> bool {
            return comparePassword(plain, encoded);
        },
        { .stop_token_ = std::move(stop) }
    );
    co_return std::move(result).take_value();
}

} // namespace service::utils
