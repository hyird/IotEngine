#pragma once

#include <cstddef>
#include <cstdint>
#include <edge.pb.h>
#include <map>
#include <string>
#include <vector>

#include <ruvia/model_schema.h>

#include "service/features/configuration/configuration.types.h"

namespace service::edge {

RUVIA_MODEL(SnapshotCalculation, RUVIA_REQUIRED_FIELD(deviceId, ruvia::model_string), RUVIA_REQUIRED_FIELD(config, ruvia::model_string), RUVIA_REQUIRED_FIELD(sources, ruvia::model_array<ruvia::model_string>));
RUVIA_MODEL(SnapshotDocument, RUVIA_OPTIONAL_FIELD(epoch, std::int64_t), RUVIA_REQUIRED_FIELD(wires, ruvia::model_array<ruvia::model_string>), RUVIA_REQUIRED_FIELD(calculations, ruvia::model_array<SnapshotCalculation>));

// Pre-generation outbox events can still carry replay and emptySnapshot.
// New events refer to immutable frames by revision and order retries by generation.
RUVIA_MODEL(
    SnapshotRequest,
    RUVIA_OPTIONAL_FIELD(actorId, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(manual, bool),
    RUVIA_OPTIONAL_FIELD(revision, std::uint64_t),
    RUVIA_OPTIONAL_FIELD(replay, bool),
    RUVIA_OPTIONAL_FIELD(generation, std::int64_t),
    RUVIA_OPTIONAL_FIELD(covered, bool),
    RUVIA_OPTIONAL_FIELD(emptySnapshot, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(errorCode, std::int64_t)
);

RUVIA_MODEL(AcquisitionSampleDocument, RUVIA_REQUIRED_FIELD(linkId, ruvia::model_string), RUVIA_REQUIRED_FIELD(modelId, ruvia::model_string), RUVIA_REQUIRED_FIELD(protocol, ruvia::model_string), RUVIA_REQUIRED_FIELD(occurredAtMs, std::int64_t), RUVIA_REQUIRED_FIELD(valuesJson, ruvia::model_string), RUVIA_REQUIRED_FIELD(storagePolicy, ruvia::model_string));

struct AcquisitionSnapshot final {
    std::uint64_t revision{};
    std::int64_t epoch = -1;
    std::string digest;
    std::size_t itemCount{};
    std::vector<std::string> wires;
    std::vector<::iot::edge::v1::ConfigItem> items;
    std::map<std::string, service::configuration::DerivedConfiguration> calculations;
};

} // namespace service::edge
