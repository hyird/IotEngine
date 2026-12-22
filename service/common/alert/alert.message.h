#pragma once

#include <string_view>

namespace service::message::alert {

// 设备配置变更通知：configuration 消费运行配置变更后发布，alert 消费后刷新告警元数据。
inline constexpr std::string_view kMetadataChangesStream{ "iot:alert:metadata-changes" };

} // namespace service::message::alert
