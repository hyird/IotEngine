#pragma once

#include <string_view>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/gb28181/device/device.types.h"
#include "service/features/gb28181/media/media.types.h"

namespace service::gb28181 {

class DeviceProjector final {
  public:
    // Projection events carry a complete Collector-side snapshot, but a new
    // Collector registry does not hydrate Service metadata before REGISTER.
    // Apply only the fields owned by the event's change kinds so an empty
    // in-memory custom name or channel list cannot erase durable state from an
    // earlier session.  A coalesced event applies the union of its kinds.
    [[nodiscard]] static ruvia::task<bool> applyDevice(
        ruvia::web_worker_context& context,
        const device::Device& device,
        device::DeviceChangeSet changes,
        std::string_view ownerToken,
        std::string_view streamMessageId
    );

    [[nodiscard]] static ruvia::task<bool> applyStream(
        ruvia::web_worker_context& context,
        const media::StreamStatus& stream,
        std::string_view ownerToken,
        std::string_view streamMessageId
    );

    [[nodiscard]] static ruvia::task<void> releaseUnownedDevice(ruvia::web_worker_context& context, std::string_view id);

    [[nodiscard]] static ruvia::task<void> releaseUnownedStream(ruvia::web_worker_context& context, const media::StreamStatus& target);
};

} // namespace service::gb28181
