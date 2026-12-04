#pragma once

#include <cstdint>
#include <stdexcept>

namespace service::auth {

inline constexpr std::int64_t kInvalidCredentialsErrorCode{ 11001 };
inline constexpr std::int64_t kAccountDisabledErrorCode{ 11002 };
inline constexpr std::int64_t kLoginRateLimitedErrorCode{ 11003 };
inline constexpr std::int64_t kRefreshTokenNotFoundErrorCode{ 11008 };

class JwtExpiredError : public std::runtime_error {
    using std::runtime_error::runtime_error;
};

class JwtInvalidError : public std::runtime_error {
    using std::runtime_error::runtime_error;
};

} // namespace service::auth
