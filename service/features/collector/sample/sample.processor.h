#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/worker_ref.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/collector/collector.types.h"
#include "service/features/ingest/ingest.processor.h"

namespace service::collector {

// 附上派生计划，把样本交给设备的归属 Worker。派生计算、去重和保留策略都在归属方执行。
class CollectorSampleProcessor final {
  public:
    CollectorSampleProcessor(const telemetry::Router& router, ruvia::worker_ref worker);

    void reload(const RuntimeSnapshot& snapshot);

    // 下一轮会重新读取的样本：投递后不等待，归属方积压超限时丢弃。
    void offer(std::span<message::ParsedDeviceMessage> samples, std::uint64_t sessionEpoch);
    // 要向设备确认的样本：回执在事务提交后完成。
    [[nodiscard]] telemetry::Receipt submit(std::span<message::ParsedDeviceMessage> samples, std::uint64_t sessionEpoch);

  private:
    void complete(message::ParsedDeviceMessage& sample, std::uint64_t sessionEpoch) const;

    const telemetry::Router& router_;
    ruvia::worker_ref worker_;
    std::map<std::string, message::CalculationPlan, std::less<>> plans_;
    std::size_t dropped_{};
    std::chrono::steady_clock::time_point nextReport_{};
};

} // namespace service::collector
