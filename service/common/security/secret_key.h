#pragma once

#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/env.h>

#include "service/utils/crypto.h"

namespace service::common {

// 进程主加密密钥，启动校验后通过 Worker 状态只读共享。
struct MasterSecretKey final {
    std::string value;
};

template <typename Context>
[[nodiscard]] inline std::string_view masterSecretKey(Context& c) {
    if constexpr (requires { c.template worker_state<MasterSecretKey>(); }) {
        const auto& state = c.template worker_state<MasterSecretKey>();
        if (!state.value.empty()) {
            return state.value;
        }
    }
    if constexpr (requires { c.env(); }) {
        if (const auto value = c.env().get("IOT_SECRET_KEY"); value && !value->empty()) {
            return *value;
        }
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
