#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/edge/config_snapshot/config_snapshot.types.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/gateway/gateway.types.h"

namespace service::edge::projection {

// Durable task transitions and the corresponding device command readbacks.
class TaskResultProjection final {
  public:
    static ruvia::task<void> confirmFirmwareReboot(ruvia::upgraded_context& context, std::string_view nodeId, std::string_view softwareVersion);
    static ruvia::task<void> saveFirmwareResult(
        ruvia::upgraded_context& context,
        const gateway::ConnectionIdentity& identity,
        const pb::FirmwareUpdateResult& result
    );
    static ruvia::task<void> saveNetworkResult(
        ruvia::upgraded_context& context,
        const gateway::ConnectionIdentity& identity,
        const pb::NetworkConfigResult& result
    );
    static ruvia::task<void> saveModemResult(
        ruvia::upgraded_context& context,
        const gateway::ConnectionIdentity& identity,
        const pb::ModemControlResult& result
    );
    static ruvia::task<void> savePlatformResult(
        ruvia::upgraded_context& context,
        const gateway::ConnectionIdentity& identity,
        const pb::PlatformConfigResult& result
    );
    static ruvia::task<void> saveVpnResult(
        ruvia::upgraded_context& context,
        const gateway::ConnectionIdentity& identity,
        const pb::VpnConfigResult& result
    );
    static ruvia::task<void> saveConfigApplied(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::ConfigApplied& result);
    static ruvia::task<void> saveConfigRejected(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::ConfigRejected& result);
    static ruvia::task<void> saveIoResult(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const pb::CommandResult& result);
    // 返回仍需提交的回读样本。
    static ruvia::task<std::optional<message::ParsedDeviceMessage>> saveCommandResult(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, const DeviceProfile& device, std::int64_t receivedAtMs, const pb::CommandResult& result, std::string_view readbackIdBytes);
};

// Both capability reports and task receipts enqueue VPN events in their own transaction.
class VpnTaskEvents final {
  public:
    // Called only by the receiving gateway's in-flight timer.
    static ruvia::task<void> expireVpn(
        ruvia::upgraded_context& context,
        const gateway::ConnectionIdentity& identity,
        std::string requestIdBytes,
        std::uint64_t configVersion
    );
    static ruvia::task<bool> vpnNeedsRetry(ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view epoch, std::string_view publicKey);
    static ruvia::task<void> enqueueVpn(ruvia::upgraded_context& context, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view operation, std::string payload);
};

} // namespace service::edge::projection
