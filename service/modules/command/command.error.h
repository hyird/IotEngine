#pragma once

#include <cstdint>

namespace service::command {

inline constexpr std::int64_t kInvalidRequestErrorCode{ 24001 };
inline constexpr std::int64_t kNotFoundErrorCode{ 24002 };
inline constexpr std::int64_t kUnavailableErrorCode{ 24003 };
inline constexpr std::int64_t kConflictErrorCode{ 24004 };
inline constexpr std::int64_t kUnsupportedCapabilityErrorCode{ 24005 };
inline constexpr std::int64_t kInternalErrorCode{ 24006 };

} // namespace service::command
