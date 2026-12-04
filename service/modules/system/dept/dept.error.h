#pragma once

#include <cstdint>

namespace service::dept {

inline constexpr std::int64_t kNotFoundErrorCode{ 14001 };
inline constexpr std::int64_t kConflictErrorCode{ 14002 };
inline constexpr std::int64_t kInvalidInputErrorCode{ 14003 };
inline constexpr std::int64_t kInvalidParentErrorCode{ 14004 };
inline constexpr std::int64_t kInUseErrorCode{ 14005 };

} // namespace service::dept
