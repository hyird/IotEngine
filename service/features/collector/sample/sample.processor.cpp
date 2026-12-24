#include "service/features/collector/sample/sample.processor.h"

#include <span>

#include "service/infra/logging/log.h"

namespace service::collector {

void CollectorSampleProcessor::offer(std::span<message::ParsedDeviceMessage> samples, std::uint64_t sessionEpoch) {
    for (auto& sample : samples) {
        sample.sessionEpoch = sessionEpoch;
    }
    const auto rejected = buffer_.offer(samples);
    if (!rejected) {
        return;
    }
    dropped_ += rejected;
    if (const auto now = std::chrono::steady_clock::now(); now >= nextReport_) {
        LOG_WARN << "[Collector] telemetry_backlog: dropped_polls=" << dropped_;
        dropped_ = 0;
        nextReport_ = now + std::chrono::seconds(10);
    }
}

telemetry::Receipt CollectorSampleProcessor::submit(std::span<message::ParsedDeviceMessage> samples, std::uint64_t sessionEpoch) {
    for (auto& sample : samples) {
        sample.sessionEpoch = sessionEpoch;
        sample.deduplicate = true;
    }
    return buffer_.submit(samples);
}

} // namespace service::collector
