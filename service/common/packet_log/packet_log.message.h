#pragma once

#include <chrono>
#include <string>
#include <string_view>

namespace service::message::packet_log {

inline constexpr std::string_view kAcquisitionPrefix = "iot:debug:v4:acquisition:";
inline constexpr std::string_view kPacketPrefix = "iot:debug:v4:packet:";
inline constexpr std::string_view kParsedValuePrefix = "parsed_value:";
inline constexpr auto kIdle = std::chrono::minutes(5);
inline constexpr std::string_view kExpireEvent = "debug.expire";

inline std::string leaseKey(std::string_view kind, std::string_view id) {
    std::string key = "iot:debug:lease:";
    key.append(kind).append(":").append(id);
    return key;
}

// Bounded debug packet indexes written by the packet log feature and read by modules.
inline std::string linkIndexKey(std::string_view linkId) {
    return "iot:debug:v4:link:" + std::string(linkId);
}

inline std::string deviceIndexKey(std::string_view deviceId) {
    return "iot:debug:v4:device:" + std::string(deviceId);
}

} // namespace service::message::packet_log
