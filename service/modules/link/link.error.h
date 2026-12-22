#pragma once

#include <cstdint>

namespace service::link {

inline constexpr std::int64_t kNotFoundErrorCode{ 15001 };
inline constexpr std::int64_t kInvalidRequestErrorCode{ 15002 };
inline constexpr std::int64_t kInvalidEndpointErrorCode{ 15003 };
inline constexpr std::int64_t kDuplicateTargetErrorCode{ 15004 };
inline constexpr std::int64_t kDuplicateNameErrorCode{ 15005 };
inline constexpr std::int64_t kImmutableConfigurationErrorCode{ 15006 };
inline constexpr std::int64_t kAccessDeniedErrorCode{ 15007 };
inline constexpr std::int64_t kLinkInUseErrorCode{ 15008 };
inline constexpr std::int64_t kStateConflictErrorCode{ 15009 };
inline constexpr std::int64_t kDispatchFailedErrorCode{ 15010 };

} // namespace service::link
