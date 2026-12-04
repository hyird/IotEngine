#pragma once

#include <cstdint>

namespace service::alert {

inline constexpr std::int64_t kInvalidRequestErrorCode{ 20001 };
inline constexpr std::int64_t kNotFoundErrorCode{ 20002 };
inline constexpr std::int64_t kConflictErrorCode{ 20003 };

} // namespace service::alert
