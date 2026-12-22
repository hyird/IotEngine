#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "service/features/gb28181/device/device.types.h"
#include "service/features/gb28181/media/media.types.h"

namespace service::gb28181 {

enum class ControlClaimResult : std::int64_t {
    kExpired = -3,
    kCancelled = -2,
    kOwnerLost = -1,
    kAlreadyClaimed = 0,
    kClaimed = 1,
};

struct ProjectionPublishResult final {
    std::string order;
    std::string current;
};

// An owner deadline claimed by one Service Worker.  The score is the claim's
// processing deadline; completion removes the member only while it is unchanged.
struct DueOwner final {
    std::string member;
    std::string score;
};

struct DueOwnerClaim final {
    std::int64_t now{ 0 };
    std::optional<std::int64_t> next;
    std::vector<DueOwner> owners;
};

// Inclusive range of local projection sequences carried by one queued event.
struct ProjectionSequenceRange final {
    std::uint64_t first{ 0 };
    std::uint64_t last{ 0 };
};

struct DeviceProjection final {
    device::Device device;
    device::DeviceChangeSet changes;
    std::string ownerToken;
    std::string projectionId;
    ProjectionSequenceRange sequences;
};

struct StreamProjection final {
    media::StreamStatus stream;
    std::string ownerToken;
    std::string projectionId;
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
