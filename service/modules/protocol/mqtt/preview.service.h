#pragma once

#include "service/common/collector/mqtt_report.h"
#include "service/common/http/http.h"
#include "service/common/telemetry/derived_point.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

class MqttPreviewService final {
  public:
    static service::common::Result<MqttPreviewResult> previewMqtt(const common::MqttReportPort& mqtt, const common::DerivedPointPort& derived, const MqttPreviewBody& body);
};

} // namespace service::protocol
