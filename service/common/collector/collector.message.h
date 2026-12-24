#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace service::message::collector {

inline constexpr std::int64_t kConnectionTtlMilliseconds = 15000;
inline constexpr std::string_view kConnectionPrefix{ "iot:v3:device:connection:" };
inline constexpr std::string_view kConnectionDeadlinesKey{ "iot:v3:device:connection:deadlines" };

inline std::string connectionKey(std::string_view deviceId) {
    return std::string(kConnectionPrefix) + std::string(deviceId);
}

// Per-Worker link runtime snapshots: <prefix><instance>:<worker index>.
inline std::string linkRuntimePrefix(std::string_view linkId) {
    return "iot:runtime:link:" + std::string(linkId) + ":worker:";
}

inline constexpr std::string_view kCommandSentPrefix{ "iot:v2:command:sent:" };
inline constexpr std::string_view kDebugAcquisitionPrefix{ "iot:debug:v4:acquisition:" };
inline constexpr std::string_view kDebugPacketPrefix{ "iot:debug:v4:packet:" };

inline std::string commandSentKey(std::string_view messageId) {
    return std::string(kCommandSentPrefix) + std::string(messageId);
}

} // namespace service::message::collector
