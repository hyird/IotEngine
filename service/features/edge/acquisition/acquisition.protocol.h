#pragma once

#include <string_view>
#include <vector>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/collector/collector.types.h"
#include "service/features/edge/edge.protocol.h"

namespace service::edge::acquisition {

// 仅解析完整业务交换；不持有连接，不执行握手，不访问数据库。
class RawAcquisition final {
  public:
    static collector::DeviceDefinition device(const std::vector<pb::ConfigItem>& items, std::string_view id);
    static message::ParsedDeviceMessage decode(const pb::TelemetryRecord& record, const collector::DeviceDefinition& device);
};
} // namespace service::edge::acquisition
