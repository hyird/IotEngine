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
    decltype(plans_) plans;
    for (const auto& device : snapshot.devices) {
        if (device.calculationConfig.empty()) {
            continue;
        }
        try {
            auto plan = derived::DerivedPointProcessor::project(device.id, device.calculationConfig);
            if (plan) {
                plans.emplace(device.id, std::move(plan));
            }
        } catch (const std::exception& error) {
            LOG_WARN << "[Collector] derived_config_invalid: device_id=" << device.id << " " << error.what();
        }
    }
    plans_ = std::move(plans);
}

void CollectorSampleProcessor::complete(message::ParsedDeviceMessage& sample, std::uint64_t sessionEpoch) const {
    sample.sessionEpoch = sessionEpoch;
    if (const auto plan = plans_.find(sample.deviceId); plan != plans_.end()) {
        sample.plan = plan->second;
    }
}

void CollectorSampleProcessor::offer(std::span<message::ParsedDeviceMessage> samples, std::uint64_t sessionEpoch) {
    for (auto& sample : samples) {
        complete(sample, sessionEpoch);
    }
    const auto rejected = router_.offer(samples);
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
    return router_.submit(worker_, samples);
}

} // namespace service::collector
