#pragma once

#include <optional>
#include <string>

#include "service/common/collector/mqtt_report.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol::internal {

MqttConfig mqttReportDevice(const ruvia::json_value& config);

std::optional<common::MqttReportLayout> validateMqtt(const common::MqttReportPort& mqtt, const ruvia::json_value& config, const MqttPreviewBody* preview = nullptr);

std::string validateMqttMessage(const common::MqttReportPort& mqtt, const MqttConfig& typed);

} // namespace service::protocol::internal
