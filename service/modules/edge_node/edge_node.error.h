#pragma once

#include <cstdint>

namespace service::edge_node {

inline constexpr std::int64_t kNotFoundErrorCode{ 17001 };
inline constexpr std::int64_t kNotApprovedErrorCode{ 17002 };
inline constexpr std::int64_t kInvalidRequestErrorCode{ 17003 };
inline constexpr std::int64_t kCapabilityUnsupportedErrorCode{ 17004 };
inline constexpr std::int64_t kDispatchFailedErrorCode{ 17005 };
inline constexpr std::int64_t kStateConflictErrorCode{ 17006 };
inline constexpr std::int64_t kPermissionDeniedErrorCode{ 17007 };
inline constexpr std::int64_t kDeleteConflictErrorCode{ 17008 };
inline constexpr std::int64_t kInUseErrorCode{ 17009 };
inline constexpr std::int64_t kEncodingFailedErrorCode{ 17010 };
inline constexpr std::int64_t kStorageFailedErrorCode{ 17011 };
inline constexpr std::int64_t kCapabilityConflictErrorCode{ 17012 };
inline constexpr std::int64_t kInternalErrorCode{ 17014 };
inline constexpr std::int64_t kUnsupportedMediaTypeErrorCode{ 17015 };
inline constexpr std::int64_t kInvalidFirmwareErrorCode{ 17017 };
inline constexpr std::int64_t kTerminalInvalidRequestErrorCode{ 17018 };
inline constexpr std::int64_t kNodeOfflineErrorCode{ 17019 };
inline constexpr std::int64_t kDiagnosticsInvalidRequestErrorCode{ 17020 };
inline constexpr std::int64_t kSerialInvalidRequestErrorCode{ 17021 };
inline constexpr std::int64_t kTerminalConflictErrorCode{ 17022 };
inline constexpr std::int64_t kTerminalBadGatewayErrorCode{ 17023 };
inline constexpr std::int64_t kTerminalTimeoutErrorCode{ 17024 };
inline constexpr std::int64_t kDiagnosticsInternalErrorCode{ 17025 };
inline constexpr std::int64_t kDiagnosticsBadGatewayErrorCode{ 17026 };
inline constexpr std::int64_t kDiagnosticsTimeoutErrorCode{ 17027 };
inline constexpr std::int64_t kSerialConflictErrorCode{ 17028 };
inline constexpr std::int64_t kSerialBadGatewayErrorCode{ 17029 };

} // namespace service::edge_node
