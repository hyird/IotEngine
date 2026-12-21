#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/edge/edge.protocol.h"

namespace service::edge::projection {

// Replacement state reported by a node, keyed by connection or receive time.
class NodeSnapshotProjection final {
  public:
    static ruvia::task<void> hydrateAuth(ruvia::web_worker_context& context);
    static ruvia::task<void> saveHello(ruvia::web_worker_context& context, const pb::Hello& hello, std::int64_t receivedAtMs);
    static ruvia::task<void> saveHeartbeat(ruvia::web_worker_context& context, std::string_view nodeId, const pb::Heartbeat& heartbeat, std::int64_t receivedAtMs);
    static ruvia::task<void> saveCapabilities(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::Envelope& envelope,
        std::int64_t receivedAtMs
    );
    static ruvia::task<void> saveDtuStatus(ruvia::web_worker_context& context, std::string_view nodeId, const pb::DtuStatus& status);
    static ruvia::task<void> saveIoState(ruvia::web_worker_context& context, std::string_view nodeId, std::uint64_t epoch, std::uint64_t sequence, const pb::ExternalIoStatus& status);
    static ruvia::task<void> saveDeviceStatus(ruvia::web_worker_context& context, std::string_view nodeId, const pb::DeviceStatusReport& report);
};

} // namespace service::edge::projection
