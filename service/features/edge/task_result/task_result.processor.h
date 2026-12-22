#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/metadata/metadata.types.h"

namespace service::edge::projection {

// Durable task transitions and the corresponding device command readbacks.
class TaskResultProjection final {
  public:
    static ruvia::task<void> confirmFirmwareReboot(ruvia::web_worker_context& context, std::string_view nodeId, std::string_view softwareVersion);
    static ruvia::task<void> saveFirmwareResult(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::FirmwareUpdateResult& result
    );
    static ruvia::task<void> saveNetworkResult(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::NetworkConfigResult& result
    );
    static ruvia::task<void> saveModemResult(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::ModemControlResult& result
    );
    static ruvia::task<void> savePlatformResult(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::PlatformConfigResult& result
    );
    static ruvia::task<void> saveVpnResult(
        ruvia::web_worker_context& context,
        std::string_view nodeId,
        const pb::VpnConfigResult& result
    );
    static ruvia::task<void> saveConfigApplied(ruvia::web_worker_context& context, std::string_view nodeId, const pb::ConfigApplied& result);
    static ruvia::task<void> saveConfigRejected(ruvia::web_worker_context& context, std::string_view nodeId, const pb::ConfigRejected& result);
    static ruvia::task<void> saveIoResult(ruvia::web_worker_context& context, std::string_view nodeId, const pb::CommandResult& result);
    static ruvia::task<void> saveCommandResult(ruvia::web_worker_context& context, const metadata::Catalog& catalog, std::string_view nodeId, std::int64_t receivedAtMs, const pb::CommandResult& result, std::string_view readbackIdBytes, std::vector<message::ParsedDeviceMessage>& telemetry);
};

// Both capability reports and task receipts enqueue VPN events in their own transaction.
class VpnTaskEvents final {
  public:
    static ruvia::task<bool> vpnNeedsRetry(ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view epoch, std::string_view publicKey);
    static ruvia::task<void> enqueueVpn(ruvia::web_worker_context& context, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view operation, std::string payload);
};

} // namespace service::edge::projection
