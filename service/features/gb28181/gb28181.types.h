#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <variant>

#include <ruvia/stop_token.h>

#include "service/features/gb28181/device/device.types.h"
#include "service/features/gb28181/media/media.types.h"

namespace service::gb28181 {

struct Owner final {
    std::size_t collector;
    std::uint64_t generation;

    friend bool operator==(Owner, Owner) = default;
};

struct DeviceProjection final {
    device::Device device;
    bool catalog{};
    Owner owner;
};

// An operator edit is not a device snapshot. It must affect its exact row,
// and cannot be merged into an unrelated catalog or status update.
struct RenameProjection final {
    std::string deviceId;
    std::string channelId;
    std::string name;
    Owner owner;
    std::chrono::steady_clock::time_point deadline;
    ruvia::stop_token stop;
};

struct StreamProjection final {
    media::StreamStatus stream;
    Owner owner;
};

using ProjectionCompletion = std::function<void(bool)>;
using ProjectionEvent = std::variant<DeviceProjection, RenameProjection, StreamProjection>;

} // namespace service::gb28181
