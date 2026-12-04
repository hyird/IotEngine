#pragma once

#include <cstdint>

namespace service::user {

inline constexpr std::int64_t kNotFoundErrorCode{ 12001 };
inline constexpr std::int64_t kConflictErrorCode{ 12002 };
inline constexpr std::int64_t kInvalidInputErrorCode{ 12003 };
inline constexpr std::int64_t kInvalidRoleErrorCode{ 12004 };
inline constexpr std::int64_t kInvalidPasswordErrorCode{ 12005 };
inline constexpr std::int64_t kInvalidDeptErrorCode{ 12006 };

} // namespace service::user
