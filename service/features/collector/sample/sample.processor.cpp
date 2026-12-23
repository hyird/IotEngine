#include "service/features/collector/sample/sample.processor.h"

#include <exception>
#include <span>
#include <utility>

#include "service/features/derived/derived.processor.h"
#include "service/infra/logging/log.h"

namespace service::collector {

CollectorSampleProcessor::CollectorSampleProcessor(const telemetry::Router& router, ruvia::worker_ref worker)
    : router_(router), worker_(std::move(worker)) {}

void CollectorSampleProcessor::reload(const RuntimeSnapshot& snapshot) {
    plans_.clear();
    for (const auto& device : snapshot.devices) {
        if (device.calculationConfig.empty()) {
            continue;
        }
        try {
            auto plan = derived::DerivedPointProcessor::project(device.id, device.calculationConfig);
            if (!plan.empty()) {
                plans_.insert_or_assign(device.id, std::move(plan));
            }
        } catch (const std::exception& error) {
            LOG_WARN << "[Collector] derived_config_invalid: device_id=" << device.id << " " << error.what();
        }
    }
}

void CollectorSampleProcessor::complete(message::ParsedDeviceMessage& sample, std::uint64_t sessionEpoch) const {
    sample.sessionEpoch = sessionEpoch;
    if (const auto plan = plans_.find(sample.deviceId); plan != plans_.end()) {
        sample.derivedJson = plan->second;
    }
}

void CollectorSampleProcessor::offer(message::ParsedDeviceMessage& sample, std::uint64_t sessionEpoch) {
    complete(sample, sessionEpoch);
    if (router_.offer(sample)) {
        return;
    }
    ++dropped_;
    if (const auto now = std::chrono::steady_clock::now(); now >= nextReport_) {
        LOG_WARN << "[Collector] telemetry_backlog: dropped_polls=" << dropped_;
        dropped_ = 0;
        nextReport_ = now + std::chrono::seconds(10);
    }
}

telemetry::Receipt CollectorSampleProcessor::submit(message::ParsedDeviceMessage& sample, std::uint64_t sessionEpoch) {
    complete(sample, sessionEpoch);
    // 设备未收到确认时会重发同一条上报。
    sample.deduplicate = true;
    return router_.submit(worker_, std::span(&sample, 1));
}

} // namespace service::collector
