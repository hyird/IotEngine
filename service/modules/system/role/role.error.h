#pragma once

#include <cstdint>

namespace service::role {

inline constexpr std::int64_t kNotFoundErrorCode{ 13001 };
inline constexpr std::int64_t kConflictErrorCode{ 13002 };
inline constexpr std::int64_t kInvalidInputErrorCode{ 13003 };
inline constexpr std::int64_t kInUseErrorCode{ 13004 };
inline constexpr std::int64_t kSystemProtectedErrorCode{ 13005 };

} // namespace service::role
