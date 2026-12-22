#pragma once

#include <cstdint>
#include <string_view>

namespace service::message {

namespace device {

// 设备未配置 timezone 时，设备本地时间按此 UTC 偏移解释。
inline constexpr std::string_view kDefaultTimezone{ "+08:00" };
} // namespace device

// 协议配置 storageIntervalSeconds 的上限（秒）；协议校验、运行投影与遥测流解码共用。
inline constexpr std::int64_t kStorageIntervalSecondsMaximum = 86400;

} // namespace service::message
