#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <span>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/ingest/ingest.processor.h"

namespace service::collector {

// 协议已固定样本的计算计划；这里仅补充提交语义并交给本 Worker 批量处理。
class CollectorSampleProcessor final {
  public:
    explicit CollectorSampleProcessor(telemetry::Buffer& buffer) : buffer_(buffer) {}

    // 下一轮会重新读取的样本：投递后不等待，积压超限时丢弃。
    void offer(std::span<message::ParsedDeviceMessage> samples, std::uint64_t sessionEpoch);
    // 要向设备确认的样本：回执在事务提交后完成。
    [[nodiscard]] telemetry::Receipt submit(std::span<message::ParsedDeviceMessage> samples, std::uint64_t sessionEpoch);

  private:
    telemetry::Buffer& buffer_;
    std::size_t dropped_{};
    std::chrono::steady_clock::time_point nextReport_{};
};

} // namespace service::collector
