#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/edge/projection/projection.types.h"

namespace service::edge::projection {

// Durable multipart uploads are finalized only after the records have been published.
class TelemetryUploads final {
  public:
    static pb::TelemetryRecord assembleTelemetryParts(const std::vector<pb::TelemetryRecord>& parts);
    static ruvia::task<std::optional<pb::TelemetryRecord>> storeTelemetryPart(
        const ruvia::redis_executor& redis,
        std::string_view nodeId,
        const pb::TelemetryRecord& record,
        std::vector<std::string>& completedUploads
    );
    static ruvia::task<void> finishTelemetryUploads(
        const ruvia::redis_executor& redis,
        const std::vector<std::string>& uploads
    );
};

class TelemetryProjection final {
  public:
    static ruvia::task<void> project(ruvia::web_worker_context& context, ProjectionState& state, const std::string& nodeId, std::int64_t receivedAtMs, pb::TelemetryBatch& records, ProjectionBatch& batch);
    static void collectTelemetry(const metadata::NodeSnapshot& devices, std::string_view nodeId, std::int64_t receivedAtMs, const pb::TelemetryRecord& record, std::vector<service::message::ParsedDeviceMessage>& messages, const std::vector<pb::ConfigItem>& parsingItems = {}, const std::map<std::string, service::configuration::DerivedConfiguration>& calculations = {});
    static ruvia::task<std::vector<DerivedDeadline>> publishTelemetry(ruvia::web_worker_context& context, ProjectionBatch& projected);
    static ruvia::task<std::optional<std::int64_t>> expireDerived(ruvia::web_worker_context& context, service::message::ParsedDeviceMessage& parsed, const service::configuration::DerivedConfiguration& config);
};

} // namespace service::edge::projection
