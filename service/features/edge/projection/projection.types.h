#pragma once

#include <map>
#include <optional>
#include <string>
#include <vector>

#include "service/common/edge/edge.message.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/features/configuration/configuration.types.h"
#include "service/features/edge/config_snapshot/config_snapshot.types.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/metadata/metadata.types.h"

namespace service::edge::projection {

// Raw-acquisition parsing items of one node, loaded on first use and dropped
// when the node's metadata changes.
struct AcquisitionConfiguration final {
    std::vector<pb::ConfigItem> items;
    std::map<std::string, service::configuration::DerivedConfiguration> calculations;
};

// The device catalog and decoding configuration come from the same immutable snapshot.
struct RecordedSnapshot final {
    AcquisitionSnapshot configuration;
    metadata::NodeSnapshot devices;
};

// Worker-local projection state; owned by ProjectionRuntime and never shared.
struct ProjectionState final {
    metadata::Catalog catalog;
    std::map<std::string, AcquisitionConfiguration, std::less<>> acquisitionConfigurations;
    // Snapshots are immutable. Bound the per-worker cache without changing replay semantics.
    std::map<std::string, RecordedSnapshot, std::less<>> acquisitionSnapshots;
};

// Effects of one projected Stream batch, applied after every entry is projected.
struct ProjectionBatch final {
    std::vector<service::message::ParsedDeviceMessage> telemetry;
    std::vector<std::string> completedUploads;
    // Telemetry message ID -> derived-point configuration of a raw acquisition.
    std::map<std::string, service::configuration::DerivedConfiguration, std::less<>> rawCalculations;
};

struct DerivedDeadline final {
    service::message::ParsedDeviceMessage parsed;
    service::configuration::DerivedConfiguration config;
    std::optional<std::int64_t> deadline;
};

// Lease, Stream and token of one projector Stream this Worker consumes.
struct ProjectorStreamOwner final {
    std::string stream;
    std::string lease;
    std::string token;
};

} // namespace service::edge::projection
