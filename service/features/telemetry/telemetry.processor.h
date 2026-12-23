#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/stream.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/features/derived/timer.processor.h"
#include "service/features/ingest/telemetry.protocol.h"

namespace service::telemetry {

// 输入和派生输出在本次认领结束前地址稳定。下游只借用同一份解析结果。
struct CommittedBatch final {
    std::vector<message::ParsedDeviceMessage> inputs;
    std::vector<message::ParsedDeviceMessage> generated;
    std::vector<contract::Observation> observations;
    std::vector<std::string> history;
};

class TelemetryProcessor final {
  public:
    TelemetryProcessor();
    ~TelemetryProcessor();
    TelemetryProcessor(const TelemetryProcessor&) = delete;
    TelemetryProcessor& operator=(const TelemetryProcessor&) = delete;

    ruvia::task<CommittedBatch> apply(ruvia::web_worker_context& context, std::span<const message::StreamMessage> messages, derived::DerivedRuntime& timers);
    // 调用方持有设备锁，替换指定时间以后的快照派生历史，不改实时检查点。
    static ruvia::task<void> persistSnapshotDerived(ruvia::web_worker_context&, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view digest, std::string_view deviceId, const std::vector<message::ParsedDeviceMessage>& messages, bool replace = false, std::optional<std::int64_t> lowerBoundMs = std::nullopt);

  private:
    struct Partition;
    std::string version_;
    std::map<std::string, std::unique_ptr<Partition>, std::less<>> partitions_;
};

[[nodiscard]] common::TelemetryPort projectionPort();

} // namespace service::telemetry
