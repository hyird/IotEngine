#include "service/features/edge/projection/projection.processor.h"

#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/redis_executor.h>

#include "service/common/edge/edge.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/features/edge/config_snapshot/config_snapshot.processor.h"
#include "service/features/edge/node_snapshot/node_snapshot.processor.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/task_result/task_result.processor.h"
#include "service/infra/logging/log.h"

namespace service::edge::projection {

ruvia::task<bool> EdgeProjector::ownsSession(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity) {
    const auto lease = co_await ruvia::redis(context).get(identity.sessionKey);
    co_return lease && *lease == identity.lease;
}

ruvia::task<void> EdgeProjector::recoverConfiguration(ruvia::upgraded_context& context, acquisition::NodeAcquisition& node) {
    co_await acquisition::AcquisitionProcessor::refresh(context, node);
    if (co_await ConfigSnapshotPublisher::recover(context, node.nodeId(), node.sessionEpoch(), node.candidate())) {
        node.invalidate();
    }
}

ruvia::task<Projected> EdgeProjector::projectTelemetry(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, acquisition::NodeAcquisition& node, std::int64_t receivedAtMs, const pb::Envelope& envelope) {
    using acquisition::TelemetryUploads;
    const auto& record = envelope.telemetry_batch().records(0);
    Projected result;
    try {
        std::optional<pb::TelemetryRecord> assembled;
        if (record.part_count() != 0 || record.part_index() != 0 || !record.report_id().empty()) {
            auto key = TelemetryUploads::key(node.nodeId(), record);
            const auto parts = co_await TelemetryUploads::store(ruvia::redis(context), key, record);
            if (parts.empty()) {
                co_return result;
            }
            result.completedUpload = std::move(key);
            // 只有历史样本使用 report_id。原报文的 record_id 留给会话去重和 ACK。
            assembled.emplace(TelemetryUploads::assemble(parts));
        }
        result.sample = co_await acquisition::AcquisitionProcessor::decode(context, node, receivedAtMs, assembled ? *assembled : record);
    } catch (const acquisition::InvalidTelemetry& error) {
        // v6 没有永久拒绝码，只有内容本身无效时才终止重传。
        LOG_ERROR << "edge telemetry dropped: node=" << node.nodeId() << " record=" << service::common::uuidText(record.record_id()) << " error=" << error.what();
    }
    if (!result.sample) {
        if (!result.completedUpload.empty()) {
            co_await TelemetryUploads::finish(ruvia::redis(context), result.completedUpload, TelemetryUploads::Outcome::Discarded);
        }
        co_return Projected{};
    }
    if (!result.sample->historyOnly && record.has_device_status() && record.device_status().device_id() == record.device_id()) {
        pb::DeviceStatusReport report;
        *report.add_devices() = record.device_status();
        co_await NodeSnapshotProjection::saveDeviceStatus(context, identity, envelope.sequence(), report);
    }
    co_return result;
}

ruvia::task<Projected> EdgeProjector::projectCommandResult(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, acquisition::NodeAcquisition& node, std::int64_t receivedAtMs, const pb::Envelope& envelope) {
    Projected result;
    const auto& command = envelope.command_result();
    if (!command.node_io_channel().empty()) {
        if (co_await ownsSession(context, identity)) {
            co_await TaskResultProjection::saveIoResult(context, identity, command);
        }
        co_return result;
    }
    if (command.device_id().size() != 16) {
        co_return result;
    }
    if (const auto* device = co_await acquisition::AcquisitionProcessor::device(context, node, service::common::uuidText(command.device_id()))) {
        result.sample = co_await TaskResultProjection::saveCommandResult(context, identity, *device, receivedAtMs, command, envelope.message_id());
    }
    co_return result;
}

ruvia::task<Projected> EdgeProjector::project(ruvia::upgraded_context& context, const gateway::ConnectionIdentity& identity, acquisition::NodeAcquisition& node, const pb::Envelope& envelope) {
    const auto receivedAtMs = service::message::utcNowMilliseconds();
    switch (envelope.payload_case()) {
        // 心跳和能力整份替换节点状态，已被新会话取代的连接不得覆盖新会话的上报。
        case pb::Envelope::kHeartbeat:
            if (!co_await session_state::refresh(ruvia::redis(context), identity.sessionKey, identity.lease)) {
                throw std::runtime_error("edge heartbeat lost session ownership");
            }
            co_await NodeSnapshotProjection::saveHeartbeat(context, identity, envelope.heartbeat(), receivedAtMs);
            break;
        case pb::Envelope::kCapabilityReport:
            if (co_await ownsSession(context, identity) &&
                co_await NodeSnapshotProjection::saveCapabilities(context, identity, envelope.capability_report(), receivedAtMs)) {
                // 下发内容取决于固件能力，须按本次上报重新比较。
                node.invalidate();
                co_await recoverConfiguration(context, node);
            }
            break;
        case pb::Envelope::kDtuStatus:
            co_await NodeSnapshotProjection::saveDtuStatus(context, identity, envelope.dtu_status());
            break;
        case pb::Envelope::kExternalIoStatus:
            co_await NodeSnapshotProjection::saveIoState(context, identity, envelope.sequence(), envelope.external_io_status());
            break;
        case pb::Envelope::kDeviceStatusReport:
            co_await NodeSnapshotProjection::saveDeviceStatus(context, identity, envelope.sequence(), envelope.device_status_report());
            break;
        case pb::Envelope::kNetworkConfigResult:
            if (co_await ownsSession(context, identity)) {
                co_await TaskResultProjection::saveNetworkResult(context, identity, envelope.network_config_result());
            }
            break;
        case pb::Envelope::kVpnConfigResult:
            co_await TaskResultProjection::saveVpnResult(context, identity, envelope.vpn_config_result());
            break;
        case pb::Envelope::kFirmwareUpdateResult:
            if (co_await ownsSession(context, identity)) {
                co_await TaskResultProjection::saveFirmwareResult(context, identity, envelope.firmware_update_result());
            }
            break;
        case pb::Envelope::kModemControlResult:
            co_await TaskResultProjection::saveModemResult(context, identity, envelope.modem_control_result());
            break;
        case pb::Envelope::kPlatformConfigResult:
            co_await TaskResultProjection::savePlatformResult(context, identity, envelope.platform_config_result());
            break;
        case pb::Envelope::kConfigApplied:
            if (co_await ownsSession(context, identity)) {
                co_await TaskResultProjection::saveConfigApplied(context, identity, envelope.config_applied());
                node.invalidate();
            }
            break;
        case pb::Envelope::kConfigRejected:
            if (co_await ownsSession(context, identity)) {
                co_await TaskResultProjection::saveConfigRejected(context, identity, envelope.config_rejected());
                // 投递截止与持久化互相独立。只有提交后重新读取，才能回到节点仍在使用的版本。
                node.invalidate();
            }
            break;
        case pb::Envelope::kTelemetryBatch:
            co_return co_await projectTelemetry(context, identity, node, receivedAtMs, envelope);
        case pb::Envelope::kCommandResult:
            co_return co_await projectCommandResult(context, identity, node, receivedAtMs, envelope);
        default:
            break;
    }
    co_return Projected{};
}

} // namespace service::edge::projection
