#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "service/common/edge/edge.message.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/features/configuration/configuration.types.h"
#include "service/features/derived/derived.types.h"
#include "service/features/edge/config_snapshot/config_snapshot.types.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/metadata/metadata.types.h"

namespace service::edge::projection {
// Each cache belongs to exactly one current configuration or immutable snapshot.
struct CalculationPlan final {
    std::string json;
    std::shared_ptr<const service::derived::DeviceCalculation> history;
};

using CalculationPlans = std::map<std::string, CalculationPlan, std::less<>>;

// Raw-acquisition parsing items of one node, loaded on first use and dropped
// when the node's metadata changes.
struct AcquisitionConfiguration final {
    std::vector<pb::ConfigItem> items;
    std::map<std::string, service::configuration::DerivedConfiguration> calculations;
    CalculationPlans plans;
};

// The device catalog and decoding configuration come from the same immutable snapshot.
struct RecordedSnapshot final {
    AcquisitionSnapshot configuration;
    metadata::NodeSnapshot devices;
    CalculationPlans plans;
};

// Worker-local projection state; owned by ProjectionRuntime and never shared.
struct ProjectionState final {
    metadata::Catalog catalog;
    std::map<std::string, AcquisitionConfiguration, std::less<>> acquisitionConfigurations;
    // Snapshots are immutable. Bound the per-worker cache without changing replay semantics.
    std::map<std::string, RecordedSnapshot, std::less<>> acquisitionSnapshots;
};

// Keep the program alive if the snapshot is evicted while projecting the batch.
// A sample index survives vector growth and is independent of record ID reuse.
struct ReplayRecord final {
    std::size_t index;
    std::int64_t revision;
    std::shared_ptr<const service::derived::DeviceCalculation> program;
};

// Effects of one projected Stream batch, applied after every entry is projected.
struct ProjectionBatch final {
    std::vector<service::message::ParsedDeviceMessage> telemetry;
    std::vector<std::string> completedUploads;
    std::vector<ReplayRecord> rawCalculations;
};

// Lease, Stream and token of one projector Stream this Worker consumes.
struct ProjectorStreamOwner final {
    std::string stream;
    std::string lease;
    std::string token;
};

} // namespace service::edge::projection
