#pragma once

#include <cstdint>

namespace service::open_access {

inline constexpr std::int64_t kNotFoundErrorCode{ 19001 };
inline constexpr std::int64_t kInvalidRequestErrorCode{ 19002 };
inline constexpr std::int64_t kConflictErrorCode{ 19003 };
inline constexpr std::int64_t kUnauthorizedErrorCode{ 19010 };
inline constexpr std::int64_t kForbiddenErrorCode{ 19011 };

} // namespace service::open_access
