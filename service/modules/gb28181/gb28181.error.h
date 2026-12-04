#pragma once

#include <cstdint>

namespace service::gb28181 {

inline constexpr std::int64_t kInvalidRequestErrorCode{ 23001 };
inline constexpr std::int64_t kNotFoundErrorCode{ 23002 };
inline constexpr std::int64_t kConflictErrorCode{ 23003 };
inline constexpr std::int64_t kBadGatewayErrorCode{ 23004 };
inline constexpr std::int64_t kServiceUnavailableErrorCode{ 23005 };
inline constexpr std::int64_t kGatewayTimeoutErrorCode{ 23006 };
inline constexpr std::int64_t kInternalErrorCode{ 23007 };

} // namespace service::gb28181
