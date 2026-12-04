#pragma once

#include <cstdint>

namespace service::link {

inline constexpr std::int64_t kNotFoundErrorCode{ 15001 };
inline constexpr std::int64_t kInvalidRequestErrorCode{ 15002 };
inline constexpr std::int64_t kInvalidEndpointErrorCode{ 15003 };
inline constexpr std::int64_t kDuplicateTargetErrorCode{ 15004 };
inline constexpr std::int64_t kDuplicateNameErrorCode{ 15005 };
inline constexpr std::int64_t kBatchEmptyErrorCode{ 15006 };
inline constexpr std::int64_t kDebugForbiddenErrorCode{ 15007 };
inline constexpr std::int64_t kPortConflictErrorCode{ 15008 };
inline constexpr std::int64_t kStateConflictErrorCode{ 15009 };
inline constexpr std::int64_t kDispatchFailedErrorCode{ 15010 };

} // namespace service::link
