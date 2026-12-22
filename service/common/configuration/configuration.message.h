#pragma once

#include <string>
#include <string_view>

namespace service::message::configuration {

inline std::string startupProjectionKey(std::string_view instance) {
    return "iot:v3:startup:configuration:" + std::string(instance);
}

inline std::string runtimeChangesStream() {
    return "iot:channel:runtime:config-work";
}

} // namespace service::message::configuration

namespace service::message::projection {
inline constexpr std::string_view kRuntimeActiveVersionKey = "iot:config:runtime:active-version";
inline constexpr std::string_view kRuntimeVersionsKey = "iot:config:runtime:versions";
inline constexpr std::string_view kRuntimeVersionPrefix = "iot:config:runtime:";

inline std::string realtimeDeviceKey(std::string_view version, std::string_view deviceId) {
    return std::string(kRuntimeVersionPrefix) + std::string(version) + ":realtime-device:" + std::string(deviceId);
}

inline std::string realtimeDevicePointsKey(std::string_view version, std::string_view deviceId) {
    return realtimeDeviceKey(version, deviceId) + ":points";
}

} // namespace service::message::projection
