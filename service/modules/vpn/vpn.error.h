#pragma once

#include <cstdint>

namespace service::vpn {

inline constexpr std::int64_t kInvalidRequestErrorCode{ 21001 };
inline constexpr std::int64_t kAddressConflictErrorCode{ 21002 };
inline constexpr std::int64_t kStateConflictErrorCode{ 21003 };
inline constexpr std::int64_t kNotFoundErrorCode{ 21004 };
inline constexpr std::int64_t kRuntimeUnavailableErrorCode{ 21005 };
inline constexpr std::int64_t kConfigCorruptedErrorCode{ 21006 };
inline constexpr std::int64_t kLeaseConflictErrorCode{ 21007 };
inline constexpr std::int64_t kEdgeBridgeUnsupportedErrorCode{ 21008 };
inline constexpr std::int64_t kRegistrationRevokedErrorCode{ 21009 };
inline constexpr std::int64_t kSubnetExhaustedErrorCode{ 21010 };
inline constexpr std::int64_t kPermissionDeniedErrorCode{ 21011 };

} // namespace service::vpn
