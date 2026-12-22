#pragma once

#include <string>
#include <string_view>

namespace service::message::alert {

inline std::string startupKey(std::string_view instance) {
    return "iot:v3:startup:alert:" + std::string(instance);
}

// 设备配置变更通知：configuration 消费运行配置变更后发布，alert 消费后刷新告警元数据。
inline constexpr std::string_view kMetadataChangesStream{ "iot:alert:metadata-changes" };

inline constexpr std::string_view kRuleDevicesKey{ "iot:alert:rule-devices" };
inline constexpr std::string_view kOfflineRulesKey{ "iot:alert:offline-rules" };
inline constexpr std::string_view kReadyKey{ "iot:alert:metadata-ready" };
inline constexpr std::string_view kOfflineDurationKeys{ "iot:alert:offline-duration-keys" };
inline constexpr std::string_view kOfflineDurationPrefix{ "iot:alert:offline-duration:" };
inline constexpr std::string_view kOfflineDeadlinesBase{ "iot:schedule:alert:offline-deadlines" };

inline std::string offlineDurationKey(std::string_view deviceId) {
    return std::string(kOfflineDurationPrefix) + std::string(deviceId);
}

} // namespace service::message::alert
