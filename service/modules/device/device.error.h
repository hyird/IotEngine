#pragma once

#include <cstdint>

namespace service::device {

inline constexpr std::int64_t kNotFoundErrorCode{ 18001 };
inline constexpr std::int64_t kInvalidRequestErrorCode{ 18002 };
inline constexpr std::int64_t kInvalidProtocolConfigErrorCode{ 18003 };
inline constexpr std::int64_t kDuplicateNameErrorCode{ 18004 };
inline constexpr std::int64_t kPermissionDeniedErrorCode{ 18005 };
inline constexpr std::int64_t kConflictErrorCode{ 18006 };
inline constexpr std::int64_t kGroupNotFoundErrorCode{ 18007 };
inline constexpr std::int64_t kGroupInvalidRequestErrorCode{ 18008 };
inline constexpr std::int64_t kGroupConflictErrorCode{ 18009 };
inline constexpr std::int64_t kInvalidShareErrorCode{ 18010 };
inline constexpr std::int64_t kGroupPermissionDeniedErrorCode{ 18015 };

} // namespace service::device
