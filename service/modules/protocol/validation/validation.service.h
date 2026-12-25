#pragma once

#include <string_view>

#include <ruvia/model_json.h>

#include "service/common/collector/mqtt_report.h"
#include "service/common/http/http.h"

namespace service::protocol {

class ProtocolValidationService final {
  public:
    // 校验协议配置。complete 为 false 时是 PATCH 片段：只校验出现的字段，MQTT 在合并后整体校验。
    // 字段约束在 protocol.types.h 的各协议 Model；这里只保留 Model 无法声明的规则：需原文案的必填、
    // 已退役字段、json_value 数字字段（保留指数与字符串写法）以及跨字段规则。
    static service::common::Result<void> validateConfig(const common::MqttReportPort& mqtt, std::string_view protocol, const ruvia::json_value& config, bool complete);
};

} // namespace service::protocol
