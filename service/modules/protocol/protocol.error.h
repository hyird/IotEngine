#pragma once

#include <cstdint>

namespace service::protocol {

inline constexpr std::int64_t kNotFoundErrorCode{ 16001 };
inline constexpr std::int64_t kUnsupportedProtocolErrorCode{ 16002 };
inline constexpr std::int64_t kInvalidNameErrorCode{ 16003 };
inline constexpr std::int64_t kInvalidConfigErrorCode{ 16004 };
inline constexpr std::int64_t kDuplicateNameErrorCode{ 16005 };
inline constexpr std::int64_t kInUseErrorCode{ 16006 };
inline constexpr std::int64_t kPermissionDeniedErrorCode{ 16007 };
inline constexpr std::int64_t kConcurrencyConflictErrorCode{ 16008 };
inline constexpr std::int64_t kExternalIoConflictErrorCode{ 16009 };
inline constexpr std::int64_t kExternalIoInvalidErrorCode{ 16010 };

} // namespace service::protocol
