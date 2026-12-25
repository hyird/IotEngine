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
    static ruvia::task<gateway::Enrollment> saveHello(ruvia::upgraded_context& context, const pb::Hello& hello, std::uint64_t epoch, std::int64_t receivedAtMs);
    static ruvia::task<void> saveHeartbeat(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::Heartbeat& heartbeat, std::int64_t receivedAtMs);
    // 首次能力报告或能力变化才需要核对配置，网口库存等单独变化不触发。
    static ruvia::task<bool> saveCapabilities(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::CapabilityReport& report, std::int64_t receivedAtMs);
    static ruvia::task<void> saveDtuStatus(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::DtuStatus& status);
    static ruvia::task<void> saveIoState(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, std::uint64_t sequence, const pb::ExternalIoStatus& status);
    static ruvia::task<void> saveDeviceStatus(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, std::uint64_t sequence, const pb::DeviceStatusReport& report);
};

} // namespace service::edge::projection
