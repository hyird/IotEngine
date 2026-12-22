#pragma once

#include <string>
#include <vector>

#include "service/common/messaging/envelope.h"
#include "service/features/collector/collector.types.h"

namespace service::collector::config {

std::string signature(const RuntimeSnapshot& snapshot);

// Redis 版本化快照的字段解码。非法字段不得作为缺省值接受。
struct SnapshotCodec final {
    static LinkDefinition link(const std::vector<message::StreamField>& fields);
    static LinkTargetDefinition target(const std::vector<message::StreamField>& fields);
    static DeviceDefinition device(const std::vector<message::StreamField>& fields);
    static ElementDefinition element(const std::vector<message::StreamField>& fields);
};

} // namespace service::collector::config
