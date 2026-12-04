#pragma once

#include <cstdint>

namespace service::sync {

inline constexpr std::int64_t kSyncValidationError{ 22001 };
inline constexpr std::int64_t kSyncRuleMissing{ 22002 };
inline constexpr std::int64_t kSyncRuleNameTaken{ 22003 };
inline constexpr std::int64_t kSyncPointInvalid{ 22004 };
inline constexpr std::int64_t kSyncRuleCycle{ 22005 };
inline constexpr std::int64_t kSyncExpressionInvalid{ 22006 };
inline constexpr std::int64_t kSyncTargetPermissionDenied{ 22007 };

} // namespace service::sync
