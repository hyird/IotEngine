#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/gateway/gateway.types.h"

namespace service::edge::projection {

// Replacement state reported by a node, ordered by receive time across connections.
class NodeSnapshotProjection final {
  public:
    static ruvia::task<void> saveHello(ruvia::upgraded_context& context, const pb::Hello& hello, std::int64_t receivedAtMs);
    static ruvia::task<void> saveHeartbeat(ruvia::upgraded_context& context, std::string_view nodeId, const pb::Heartbeat& heartbeat, std::int64_t receivedAtMs);
    static ruvia::task<void> saveCapabilities(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::CapabilityReport& report, std::int64_t receivedAtMs);
    static ruvia::task<void> saveDtuStatus(ruvia::upgraded_context& context, std::string_view nodeId, const pb::DtuStatus& status);
    static ruvia::task<void> saveIoState(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, std::uint64_t sequence, const pb::ExternalIoStatus& status);
    static ruvia::task<void> saveDeviceStatus(ruvia::upgraded_context& context, std::string_view nodeId, const pb::DeviceStatusReport& report);
};

} // namespace service::edge::projection
