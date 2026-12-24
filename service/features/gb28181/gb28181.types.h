#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <variant>
#include <vector>

#include "service/features/gb28181/device/device.types.h"
#include "service/features/gb28181/media/media.types.h"

namespace service::gb28181 {

struct Owner final {
    std::size_t collector;
    std::uint64_t generation;

    friend bool operator==(Owner, Owner) = default;
};

// Consecutive changes need no allocation. A gap belongs to other aggregates,
// even if their changes were queued between two snapshots of this one.
struct ProjectionSequenceRange final {
    struct Gap {
        std::uint64_t first;
        std::uint64_t last;
    };

    std::uint64_t first{ 0 };
    std::uint64_t last{ 0 };
    std::vector<Gap> gaps{};

    void append(std::uint64_t sequence);
    [[nodiscard]] bool overlaps(std::uint64_t after, std::uint64_t through) const;
};

struct DeviceProjection final {
    device::Device device;
    device::DeviceChangeSet changes;
    Owner owner;
    ProjectionSequenceRange sequences;
};

struct StreamProjection final {
    media::StreamStatus stream;
    Owner owner;
    ProjectionSequenceRange sequences;
};

using ProjectionCompletion = std::function<void(bool)>;

// A barrier completes with true only when every projection sequence in
// (after, through] has been durably confirmed.
struct ProjectionBarrier final {
    ProjectionCompletion complete;
    std::uint64_t after{ 0 };
    std::uint64_t through{ 0 };
};

using ProjectionEvent = std::variant<DeviceProjection, StreamProjection, ProjectionBarrier>;

} // namespace service::gb28181
