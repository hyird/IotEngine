#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "service/common/messaging/redis_scope.h"

namespace service::message::collector {

inline constexpr std::int64_t kConnectionTtlMilliseconds = 15000;
inline constexpr std::string_view kConnectionPrefix{ "iot:v3:device:connection:" };
inline constexpr std::string_view kConnectionDeadlinesKey{ "iot:v3:device:connection:deadlines" };
inline constexpr std::string_view kLinkOwnerPrefix{ "iot:v2:owner:link:" };

// 进程退出后 Redis 会移除订阅，而连接和链路租约可能仍在有效期内。
inline std::string presenceChannel(const RedisChannelScope& scope, std::string_view instance) {
    return scope.name({ "collector:online:", instance });
}

inline std::string connectionKey(std::string_view deviceId) {
    return std::string(kConnectionPrefix) + std::string(deviceId);
}

inline std::string linkOwnerKey(std::string_view linkId) {
    return std::string(kLinkOwnerPrefix) + std::string(linkId);
}

// Per-Worker link runtime snapshots: <prefix><instance>:<worker index>.
inline std::string linkRuntimePrefix(std::string_view linkId) {
    return "iot:runtime:link:" + std::string(linkId) + ":worker:";
}

inline constexpr std::string_view kTargetOwnerPrefix{ "iot:v2:owner:target:" };
inline constexpr std::string_view kCommandSentPrefix{ "iot:v2:command:sent:" };
inline constexpr std::string_view kDebugAcquisitionPrefix{ "iot:debug:v4:acquisition:" };
inline constexpr std::string_view kDebugPacketPrefix{ "iot:debug:v4:packet:" };

inline std::string targetOwnerKey(std::string_view linkId, std::string_view targetId) {
    return std::string(kTargetOwnerPrefix) + std::string(linkId) + ":" + std::string(targetId);
}

inline std::string commandSentKey(std::string_view messageId) {
    return std::string(kCommandSentPrefix) + std::string(messageId);
}

} // namespace service::message::collector
