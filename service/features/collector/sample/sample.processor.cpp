#include "service/features/collector/sample/sample.processor.h"

#include <span>

#include "service/infra/logging/log.h"

namespace service::collector {

void CollectorSampleProcessor::complete(message::ParsedDeviceMessage& sample, std::uint64_t sessionEpoch) const {
    sample.sessionEpoch = sessionEpoch;
    if (snapshot_ && !snapshot_->plans.empty()) {
        if (const auto plan = snapshot_->plans.find(sample.deviceId); plan != snapshot_->plans.end()) {
            sample.plan = plan->second;
        }
    }
}

void CollectorSampleProcessor::offer(std::span<message::ParsedDeviceMessage> samples, std::uint64_t sessionEpoch) {
    for (auto& sample : samples) {
        complete(sample, sessionEpoch);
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
        complete(sample, sessionEpoch);
        sample.deduplicate = true;
    }
    return buffer_.submit(samples);
}

} // namespace service::collector
