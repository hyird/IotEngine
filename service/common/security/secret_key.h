#pragma once

#include <chrono>
#include <stdexcept>
#include <string>
#include <string_view>

#include "service/utils/crypto.h"

namespace service::common {

// 进程主加密密钥，启动校验后通过 Worker 状态只读共享。
struct MasterSecretKey final {
    std::string value;
};

// JWT 签发与校验配置，启动校验后通过 Worker 状态只读共享，不在请求路径重复查环境变量。
struct AuthTokenConfig final {
    std::string accessSecret;
    std::string refreshSecret;
    std::chrono::seconds accessExpiresIn{ std::chrono::hours(1) };
    std::chrono::seconds refreshExpiresIn{ std::chrono::hours(24 * 30) };
};

template <typename Context>
[[nodiscard]] inline std::string_view masterSecretKey(Context& c) {
    const auto& state = c.template worker_state<MasterSecretKey>();
    if (!state.value.empty()) {
        return state.value;
    }
    throw std::runtime_error("IOT_SECRET_KEY is not configured on worker state");
}

[[nodiscard]] inline std::string encryptPersistedSecret(
    std::string_view masterKey,
    std::string_view aad,
    std::string_view plaintext
) {
    if (plaintext.empty()) {
        return {};
    }
    return service::utils::encryptSecret(masterKey, aad, plaintext);
}

[[nodiscard]] inline std::string decryptPersistedSecret(
    std::string_view masterKey,
    std::string_view aad,
    std::string_view stored
) {
    if (stored.empty()) {
        return {};
    }
    const auto decrypted = service::utils::decryptSecret(masterKey, aad, stored);
    if (!decrypted) {
        throw std::runtime_error("Failed to decrypt persisted secret");
    }
    return *decrypted;
}

} // namespace service::common
