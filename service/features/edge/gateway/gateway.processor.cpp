#include "service/features/edge/gateway/gateway.processor.h"

#include <cstring>
#include <fstream>
#include <span>

#include <ruvia/crypto.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/redis_executor.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/edge/config_snapshot/config_snapshot.processor.h"
#include "service/features/edge/projection/publisher.processor.h"
#include "service/features/edge/serial_debug/serial_debug.processor.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/terminal/terminal.processor.h"
#include "service/features/packet_log/packet_log.processor.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/command/command.tables.entity.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"

namespace service::edge::gateway {
namespace {

ruvia::db_expr epochMilliseconds(const ruvia::db_expr& timestamp) {
    const auto seconds = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, timestamp);
    const auto milliseconds = seconds * ruvia::db_expr::value(std::int64_t{ 1000 });
    return ruvia::db_expr::call("floor", { milliseconds }).cast(ruvia::db_data_type::big_int);
}

ruvia::task<void> storeDebugPacket(ruvia::upgraded_context& c, std::string_view nodeId, const pb::RawPacket& packet) {
    if (!packet.debug() || packet.endpoint_id().size() != 16 || (packet.payload().empty() && packet.acquisition_state().empty() && !packet.has_parsed_value()) ||
        packet.payload().size() > 4096 || (packet.direction() != "RX" && packet.direction() != "TX" && packet.direction() != "TX_ATTEMPT" && packet.direction() != "RX_DROP")) {
        co_return;
    }
    const auto acquisitionId = protocol::debugAcquisitionId(nodeId, packet);
    const auto linkId = service::common::uuidText(packet.endpoint_id());
    const auto deviceId = packet.device_id().size() == 16 ? service::common::uuidText(packet.device_id()) : std::string{};
    using Link = service::link::entities::LinkEntity;
    using Node = service::edge_node::entities::EdgeNodeEntity;
    auto linkBuilder = db(c).repository<Link>().query_builder("link");
    linkBuilder.select({ Link::column<"debug_enabled">("link").select(), Node::column<"name">("node").as("node_name") })
        .join<Node>(ruvia::db_join_type::left, "node", Node::column<"id">("node") == Link::column<"edge_node_id">("link"))
        .where(Link::column<"id">("link") == linkId && Link::column<"edge_node_id">("link") == nodeId && Link::column<"deleted_at">("link").is_null());
    const auto link = co_await linkBuilder.get_first<persistence::DebugLink>();
    if (!link) {
        co_return;
    }
    const bool captureLink = link->get<"debug_enabled">() && !packet.device_only();
    bool captureDevice = false;
    if (!deviceId.empty()) {
        using Device = service::device::entities::DeviceEntity;
        auto deviceBuilder = db(c).repository<Device>().query_builder();
        deviceBuilder.select({ Device::column<"debug_enabled">().select() })
            .where(Device::column<"id">() == deviceId && Device::column<"link_id">() == linkId && Device::column<"deleted_at">().is_null());
        const auto enabled = co_await deviceBuilder.get_scalar<bool>();
        if (!enabled) {
            co_return;
        }
        captureDevice = *enabled;
    }
    if (!captureLink && !captureDevice) {
        co_return;
    }
    if (packet.payload().empty() && !packet.has_parsed_value() && packet.acquisition_state() != "running") {
        co_await packet_log::DebugPacketProcessor::finishAcquisition(redis(c), c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, acquisitionId, packet.acquisition_state());
        co_return;
    }
    std::string parsedJson;
    if (packet.has_parsed_value()) {
        if (packet.direction() != "RX" || packet.parsed_value().ByteSizeLong() > 12288 || deviceId.empty()) {
            co_return;
        }
        pb::TelemetryRecord decoded;
        auto* value = decoded.add_values();
        *value = packet.parsed_value();
        if (value->element_id().empty()) {
            co_return;
        }
        decoded.set_protocol(pb::PROTOCOL_SL651); // Allows existing binary-value formatting; no wire decoding.
        parsedJson = protocol::TelemetryValues::telemetryJson(decoded);
    }
    const auto nodeName = link->is_null<"node_name">() ? std::string_view{} : std::string_view(link->get<"node_name">());
    co_await packet_log::DebugPacketProcessor::recordPacket(redis(c), c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, c.worker_state<service::common::UuidV7State>(), linkId, deviceId, packet.direction(), "edge", packet.client_address(), std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(packet.payload().data()), packet.payload().size()), packet.observed_at_ms(), captureLink, captureDevice, std::string(nodeId) + ":" + service::common::uuidText(packet.packet_id()), packet.status(), packet.reason(), parsedJson, packet.reply_to_packet_id().size() == 16 ? std::string(nodeId) + ":" + service::common::uuidText(packet.reply_to_packet_id()) : std::string{}, packet.has_parsed_value(), packet.payload_offset(), acquisitionId, nodeId, nodeName);
}

bool projectedPayload(const pb::Envelope& input) {
    switch (input.payload_case()) {
        case pb::Envelope::kHeartbeat:
        case pb::Envelope::kCapabilityReport:
        case pb::Envelope::kNetworkConfigResult:
        case pb::Envelope::kVpnConfigResult:
        case pb::Envelope::kFirmwareUpdateResult:
        case pb::Envelope::kModemControlResult:
        case pb::Envelope::kPlatformConfigResult:
        case pb::Envelope::kConfigApplied:
        case pb::Envelope::kConfigRejected:
        case pb::Envelope::kTelemetryBatch:
        case pb::Envelope::kCommandResult:
        case pb::Envelope::kDeviceStatusReport:
        case pb::Envelope::kDtuStatus:
        case pb::Envelope::kExternalIoStatus:
            return true;
        default:
            return false;
    }
}

ruvia::task<void> saveLogResult(ruvia::upgraded_context& c, std::string_view nodeId, const pb::LogResult& result) {
    if (result.request_id().size() != 16) {
        co_return;
    }
    service::edge_node::entities::NodeResultRecord record;
    if (!result.SerializeToString(&record.protobufBytes)) {
        co_return;
    }
    const auto id = service::common::uuidText(result.request_id());
    const auto& scope = c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
    const auto key = service::message::edge::logResultKey(scope, id);
    const auto snapshot = service::message::edge::logSnapshotKey(nodeId);
    const auto channel = service::message::live::channel(scope, service::message::live::topic::kEdgeLogs);
    const std::string_view keys[]{ key, snapshot, channel };
    const std::string_view args[]{ record.protobufBytes, result.success() ? "1" : "0", nodeId };
    static const ruvia::redis_script script{ kSaveLogResultScript };
    const auto saved = co_await ruvia::redis(c).eval_script(script, keys, args);
    if (saved.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("persist edge log result", saved);
    }
}

template <typename Result>
ruvia::task<void> saveNodeResult(ruvia::upgraded_context& c, std::string key, const Result& result) {
    if (result.request_id().size() != 16) {
        co_return;
    }
    service::edge_node::entities::NodeResultRecord record;
    if (!result.SerializeToString(&record.protobufBytes)) {
        throw std::runtime_error("cannot serialize node control result");
    }
    const std::string_view keys[]{ key };
    const std::string_view args[]{ record.protobufBytes };
    static const ruvia::redis_script script{ kSaveNodeResultScript };
    const auto saved = co_await ruvia::redis(c).eval_script(script, keys, args);
    if (saved.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("persist edge control result", saved);
    }
}

ruvia::task<std::optional<std::int64_t>> claimCommand(
    ruvia::upgraded_context& context,
    std::string_view operationId,
    std::string_view nodeId
) {
    using Attempt = service::command::entities::CommandAttemptEntity;
    using Operation = service::command::entities::CommandOperationEntity;
    const auto deadlineMs = epochMilliseconds(Attempt::column<"deadline">("a").to_expr());
    auto claimBuilder = db(context).repository<Attempt>().update_builder("a");
    ruvia::pg_write_query_builder(claimBuilder.set(Attempt::column<"sent_at">().set_now())).update_from<Operation>("o").builder().and_where(Attempt::column<"operation_id">("a").to_expr() == ruvia::db_expr::value(operationId).cast(ruvia::db_data_type::uuid)).and_where(Operation::column<"id">("o") == Attempt::column<"operation_id">("a")).and_where(Attempt::column<"node_id">("a").to_expr() == ruvia::db_expr::value(nodeId)).and_where(Attempt::column<"sent_at">("a").is_null()).and_where(Attempt::column<"deadline">("a").to_expr() > ruvia::db_expr::now()).and_where(Operation::column<"status">("o").in({ "DISPATCHING", "AWAITING_RESULT" })).returning({ { "deadline_ms", deadlineMs } });
    // get_scalars rejects a NULL deadline after sent_at commits. Only a
    // missing row means no claim; the sweep resolves a bad claim to UNKNOWN.
    const auto claimed = co_await claimBuilder.get_scalars<std::int64_t>();
    if (claimed.empty()) {
        co_return std::nullopt;
    }
    co_return claimed.front();
}

ruvia::task<std::optional<FirmwareSource>> loadFirmwareSource(
    ruvia::upgraded_context& context,
    std::string_view requestId,
    std::string_view nodeId
) {
    using Firmware = service::edge_node::entities::EdgeFirmwareEntity;
    using Task = service::edge_node::entities::EdgeTaskEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    auto firmwareBuilder = db(context).repository<Task>().query_builder("task");
    firmwareBuilder.select({ Firmware::column<"storage_path">("firmware").select(), Firmware::column<"size_bytes">("firmware").select() })
        .join<Firmware>(ruvia::db_join_type::inner, "firmware", Firmware::column<"id">("firmware").to_expr().cast(db_data_type::text) == ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "firmware_id"))
        .and_where(Task::column<"id">("task").to_expr() == db_expr::value(requestId).cast(db_data_type::uuid))
        .and_where(Task::column<"node_id">("task").to_expr() == db_expr::value(nodeId).cast(db_data_type::uuid))
        .and_where(Task::column<"task_type">("task") == "firmware");
    auto row = co_await firmwareBuilder.get_first<Firmware>();
    if (!row || row->get<"storage_path">().empty() || row->get<"size_bytes">() <= 0) {
        co_return std::nullopt;
    }
    FirmwareSource source;
    source.sizeBytes = static_cast<std::uint64_t>(row->get<"size_bytes">());
    source.storagePath = std::move(*row).take<"storage_path">();
    co_return source;
}

} // namespace

std::uint64_t GatewayProcessor::newSessionEpoch() {
    std::uint64_t value{};
    if (!ruvia::fill_random_bytes(std::as_writable_bytes(std::span(&value, 1)))) {
        throw std::runtime_error("edge session epoch generation failed");
    }
    return value == 0 ? 1 : value;
}

GatewayProcessor::ConnectionRegistration::ConnectionRegistration(
    ruvia::upgraded_context& context,
    const ConnectionIdentity& identity,
    std::function<void()> wake,
    std::function<void(std::string_view)> failure
) : dispatcher_(context.worker_state<SessionDispatcher>()),
    nodeId_(identity.nodeId), epoch_(identity.epoch) {
    dispatcher_.registerSession(std::string(nodeId_), epoch_, std::move(wake), std::move(failure));
}

GatewayProcessor::ConnectionRegistration::~ConnectionRegistration() {
    dispatcher_.unregisterSession(nodeId_, epoch_);
}

ruvia::task<std::optional<Enrollment>> GatewayProcessor::acceptHello(
    ruvia::upgraded_context& c,
    std::size_t workerIndex,
    std::string_view wire,
    std::string_view imei
) {
    const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    if (!co_await ProjectionPublisher::publishIngress(
            ruvia::redis(c),
            worker.channels,
            workerIndex,
            wire,
            service::message::utcNowMilliseconds(),
            worker.instanceId
        )) {
        co_return std::nullopt;
    }
    co_return co_await loadEnrollment(c, imei);
}

ruvia::task<IngressStatus> GatewayProcessor::openSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity) {
    const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    if (!co_await session_state::claim(
            ruvia::redis(c),
            worker.channels,
            identity.nodeId,
            identity.epoch,
            identity.workerIndex,
            worker.instanceId
        )) {
        co_return IngressStatus::SessionReplaced;
    }
    // Metadata must precede all subsequent payloads on the same durable
    // Worker-isolated stream so reconnects rebuild the local projection.
    if (!co_await ProjectionPublisher::publishMetadata(ruvia::redis(c), worker.channels, identity.workerIndex, identity.nodeId, worker.instanceId)) {
        co_await closeSession(c, identity);
        co_return IngressStatus::WorkerLeaseLost;
    }
    co_return IngressStatus::Accepted;
}

ruvia::task<bool> GatewayProcessor::renewSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity) {
    const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    co_return co_await session_state::refresh(
        ruvia::redis(c),
        worker.channels,
        identity.nodeId,
        identity.epoch,
        identity.workerIndex,
        worker.instanceId
    );
}

ruvia::task<void> GatewayProcessor::closeSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity) {
    const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    (void)co_await session_state::release(
        ruvia::redis(c),
        worker.channels,
        identity.nodeId,
        identity.epoch,
        identity.workerIndex,
        worker.instanceId
    );
}

ruvia::task<IngressStatus> GatewayProcessor::acceptIngress(
    ruvia::upgraded_context& c,
    const ConnectionIdentity& identity,
    const pb::Envelope& envelope,
    std::string_view wire,
    bool freshTelemetry
) {
    const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    if (freshTelemetry && projectedPayload(envelope) &&
        !co_await ProjectionPublisher::publishIngress(
            ruvia::redis(c),
            c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels,
            identity.workerIndex,
            wire,
            service::message::utcNowMilliseconds(),
            worker.instanceId
        )) {
        co_return IngressStatus::WorkerLeaseLost;
    }
    co_return IngressStatus::Accepted;
}

// Transport acknowledgements are produced only after the corresponding
// business operation has accepted the payload.
ruvia::task<void> GatewayProcessor::acceptPayload(
    ruvia::upgraded_context& c,
    const ConnectionIdentity& identity,
    const pb::Envelope& input,
    bool capabilitySeen,
    std::uint64_t configSentAtMs
) {
    const terminal_state::ConnectionIdentity terminalIdentity{
        identity.nodeId,
        identity.epoch,
        identity.workerIndex
    };
    switch (input.payload_case()) {
        case pb::Envelope::kHeartbeat: {
            constexpr std::uint64_t retryIntervalMs = 30000;
            const auto now = service::message::utcNowMilliseconds();
            if (capabilitySeen && (configSentAtMs == 0 || now - configSentAtMs >= retryIntervalMs)) {
                co_await ConfigSnapshotPublisher::requeueIfStale(
                    c,
                    identity.nodeId,
                    input.heartbeat().active_config_version()
                );
            }
            break;
        }
        case pb::Envelope::kRawPacket:
            if (input.raw_packet().packet_id().size() == 16) {
                co_await storeDebugPacket(c, identity.nodeId, input.raw_packet());
            }
            break;
        case pb::Envelope::kSerialDebugEvent:
            co_await serial_debug::SerialDebugProcessor::saveEvent(
                c,
                identity.nodeId,
                session_state::value(identity.epoch, identity.workerIndex, c.worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId),
                input.serial_debug_event()
            );
            break;
        case pb::Envelope::kTerminalData:
            co_await terminal_state::TerminalProcessor::saveTerminalData(c, terminalIdentity, input.terminal_data());
            break;
        case pb::Envelope::kTerminalDataAck:
            co_await terminal_state::TerminalProcessor::saveTerminalDataAck(c, terminalIdentity, input.terminal_data_ack());
            break;
        case pb::Envelope::kTerminalOpened:
            co_await terminal_state::TerminalProcessor::saveTerminalOpened(c, terminalIdentity, input.terminal_opened());
            break;
        case pb::Envelope::kTerminalClose:
            co_await terminal_state::TerminalProcessor::saveTerminalClose(c, terminalIdentity, input.terminal_close());
            break;
        case pb::Envelope::kLogResult:
            co_await saveLogResult(c, identity.nodeId, input.log_result());
            break;
        case pb::Envelope::kModbusGatewayResult:
            if (input.modbus_gateway_result().request_id().size() == 16) {
                co_await saveNodeResult(c, service::message::edge::modbusGatewayResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, identity.nodeId, service::common::uuidText(input.modbus_gateway_result().request_id())), input.modbus_gateway_result());
            }
            break;
        case pb::Envelope::kLogLevelResult:
            if (input.log_level_result().request_id().size() == 16) {
                co_await saveNodeResult(c, service::message::edge::logLevelResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, service::common::uuidText(input.log_level_result().request_id())), input.log_level_result());
            }
            break;
        default:
            break;
    }
}

bool GatewayProcessor::queuedEnvelopeIsCurrent(
    const pb::Envelope& envelope,
    const ConnectionIdentity& identity,
    std::uint64_t now
) {
    return !(envelope.has_serial_debug_request() || (envelope.has_command_request() && !envelope.command_request().node_io_channel().empty())) ||
        (envelope.session_epoch() == identity.epoch &&
         envelope.protocol_version() == service::message::edge::kProtocolVersion &&
         envelope.created_at_ms() <= now && now - envelope.created_at_ms() <= 15000);
}

EgressQueues GatewayProcessor::egressQueues(std::string_view nodeId) {
    return {
        service::message::edge::configKey(nodeId),
        service::message::terminal::terminalInputKey(nodeId),
        service::message::serial_debug::inputKey(nodeId),
        service::message::edge::commandQueueKey(nodeId),
        service::message::edge::vpnQueueKey(nodeId),
        service::message::edge::egressKey(nodeId),
    };
}

// One pop per call preserves the bounded drain's treatment of invalid and
// stale entries. Device commands claim their persisted attempt exactly once.
ruvia::task<std::optional<QueuedEnvelope>> GatewayProcessor::takeQueuedEnvelope(
    ruvia::upgraded_context& c,
    const ConnectionIdentity& identity,
    std::string_view key
) {
    auto wire = co_await ruvia::redis(c).lpop(key);
    if (!wire) {
        co_return std::nullopt;
    }
    QueuedEnvelope result{ std::move(*wire) };
    if (!protocol::decode(result.wire, result.envelope) ||
        !queuedEnvelopeIsCurrent(result.envelope, identity, service::message::utcNowMilliseconds())) {
        co_return result;
    }
    if (result.envelope.has_vpn_config_request()) {
        const auto& request = result.envelope.vpn_config_request();
        if (request.request_id().size() != 16) {
            co_return result;
        }
        using Task = service::edge_node::entities::EdgeTaskEntity;
        const auto id = service::common::uuidText(request.request_id());
        const auto epoch = std::to_string(identity.epoch);
        const auto version = std::to_string(request.config_version());
        const auto body = Task::column<"request">().to_expr();
        auto claim = ruvia::db(c).repository<Task>().update_builder();
        // An offline queue may contain superseded revisions. Record the session
        // that actually receives the request, not the one that scheduled it.
        claim.set(Task::column<"status">().set("running"))
            .set(Task::column<"updated_at">().set_now())
            .set(Task::column<"request">().set(ruvia::pg_expr::jsonb_set(body, { "sessionEpoch" }, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr::value(epoch).cast(ruvia::db_data_type::text) }))))
            .where(Task::column<"id">() == id)
            .and_where(Task::column<"node_id">() == identity.nodeId)
            .and_where(Task::column<"task_type">() == "vpn")
            .and_where(ruvia::pg_expr::json_text_equals(body, "configVersion", version))
            .and_where((Task::column<"status">() == "pending") || ((Task::column<"status">() == "running") && (ruvia::pg_expr::json_get_text(body, "sessionEpoch") != ruvia::db_expr::value(epoch))));
        if (!(co_await claim.execute()).affected_rows()) {
            co_return result;
        }
    } else if (result.envelope.has_command_request() && !result.envelope.command_request().node_io_channel().empty()) {
        using Task = service::edge_node::entities::EdgeTaskEntity;
        auto claim = ruvia::db(c).repository<Task>().update_builder();
        const auto id = service::common::uuidText(result.envelope.command_request().command_id());
        const auto deadline = ruvia::pg_expr::json_get_text(Task::column<"request">().to_expr(), "startBeforeMs").cast(ruvia::db_data_type::big_int);
        const auto now = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()) * ruvia::db_expr::value(std::int64_t{ 1000 });
        claim.set(Task::column<"status">().set("running")).set(Task::column<"updated_at">().set_now()).where((Task::column<"id">() == id && Task::column<"node_id">() == identity.nodeId && Task::column<"task_type">() == service::message::edge::kIoTaskType && Task::column<"status">() == std::string_view("pending"))).and_where(deadline > now);
        if (!(co_await claim.execute()).affected_rows()) {
            co_return result;
        }
        co_await service::live::notifyOutboxIfWorker(c);
    } else if (result.envelope.has_command_request()) {
        const auto id = service::common::uuidText(result.envelope.command_request().command_id());
        const auto deadlineMs = co_await claimCommand(c, id, identity.nodeId);
        if (!deadlineMs) {
            co_return result;
        }
        applyCommandDeadline(*result.envelope.mutable_command_request(), deadlineMs);
    }
    result.deliver = true;
    co_return result;
}

ruvia::task<void> GatewayProcessor::returnUndelivered(
    ruvia::upgraded_context& c,
    std::string_view key,
    const QueuedEnvelope& item
) {
    // Physical commands cannot be replayed after claiming transmission;
    // serial requests belong to a short-lived session. Other tasks retain
    // their existing reconnect/retry contract and original unbound bytes.
    if (!item.envelope.has_command_request() && !item.envelope.has_serial_debug_request()) {
        (void)co_await ruvia::redis(c).lpush(key, item.wire);
    }
}

ruvia::task<pb::FirmwareChunk> GatewayProcessor::firmwareChunk(
    ruvia::upgraded_context& c,
    std::string_view nodeId,
    FirmwareTransfer& transfer,
    const pb::FirmwareChunkRequest& request
) {
    const bool sameRequest = transfer.loaded &&
        std::memcmp(transfer.requestId.data(), request.request_id().data(), 16) == 0;
    if (!sameRequest) {
        transfer.loaded = false;
        transfer.path.clear();
        transfer.size = 0;
        const auto requestId = service::common::uuidText(request.request_id());
        if (const auto source = co_await loadFirmwareSource(c, requestId, nodeId)) {
            std::memcpy(transfer.requestId.data(), request.request_id().data(), 16);
            transfer.path = std::filesystem::path(source->storagePath);
            transfer.size = source->sizeBytes;
            transfer.loaded = true;
        }
    }
    pb::FirmwareChunk chunk;
    chunk.set_request_id(request.request_id());
    chunk.set_offset(request.offset());
    if (!transfer.loaded) {
        chunk.set_error("firmware transfer source is unavailable");
        co_return chunk;
    }
    auto value = (co_await c.run_blocking_joined(
                      [path = transfer.path, size = transfer.size, offset = request.offset()] {
                          return readFirmwareChunk(path, size, offset);
                      }
                  )).take_value();
    if (!value.error.empty()) {
        chunk.set_error(value.error);
    } else {
        chunk.set_data(std::move(value.data));
        chunk.set_eof(value.eof);
    }
    co_return chunk;
}

ruvia::task<Enrollment> GatewayProcessor::loadEnrollment(ruvia::upgraded_context& c, std::string_view imei, std::string_view pendingNodeId) {
    const auto value = co_await ruvia::redis(c).get(service::message::edge::authKey(imei));
    if (value) {
        auto record = EnrollmentRecord::decode(std::string_view(value->data(), value->size()));
        if (record) {
            co_return Enrollment{ std::move(record->nodeId), record->status == "approved" };
        }
    }
    co_return Enrollment{ pendingNodeId.empty() ? service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()) : std::string(pendingNodeId), false };
}

ruvia::task<std::int64_t> GatewayProcessor::databaseTimeMilliseconds(ruvia::upgraded_context& context) {
    auto clock = db(context).repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
    clock.from_nothing().select(epochMilliseconds(ruvia::pg_expr::clock_timestamp()), "now_ms");
    const auto milliseconds = co_await clock.get_scalar<std::int64_t>();
    if (!milliseconds) {
        throw std::runtime_error("PostgreSQL clock sample is unavailable");
    }
    co_return *milliseconds;
}

void GatewayProcessor::applyCommandDeadline(pb::CommandRequest& request, std::optional<std::int64_t> deadlineMs) {
    if (request.has_start_before_ms()) {
        throw std::invalid_argument("command start deadline must come from its persisted attempt");
    }
    if (!deadlineMs) {
        throw std::invalid_argument("negotiated command start deadline is unavailable");
    }
    request.set_start_before_ms(*deadlineMs);
}

FirmwareChunk GatewayProcessor::readFirmwareChunk(const std::filesystem::path& path, std::uint64_t expectedSize, std::uint64_t offset) {
    FirmwareChunk result;
    std::error_code error;
    const auto actualSize = std::filesystem::file_size(path, error);
    if (error || actualSize != expectedSize) {
        result.error = "firmware storage size mismatch";
        return result;
    }
    if (offset >= expectedSize) {
        result.error = "firmware chunk offset is outside the image";
        return result;
    }
    const auto remaining = expectedSize - offset;
    const auto size = static_cast<std::size_t>(
        std::min<std::uint64_t>(remaining, kFirmwareChunkSize)
    );
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        result.error = "firmware storage cannot be opened";
        return result;
    }
    input.seekg(static_cast<std::streamoff>(offset));
    result.data.resize(size);
    input.read(result.data.data(), static_cast<std::streamsize>(size));
    if (input.gcount() != static_cast<std::streamsize>(size)) {
        result.data.clear();
        result.error = "firmware storage read failed";
        return result;
    }
    result.eof = offset + size == expectedSize;
    return result;
}

// Cleanup only touches files this service names: <uuid>.bin directly inside
// the firmware directory. Both paths must already be absolute and normalized.
bool GatewayProcessor::managedFirmwareFile(const std::filesystem::path& path, const std::filesystem::path& directory) {
    return path.parent_path() == directory && path.extension() == ".bin" &&
        ruvia::uuid::try_parse(path.stem().string());
}

// Stored paths are resolved like the upload path that wrote them; an
// unresolvable value is treated as unowned and never deleted.
std::filesystem::path GatewayProcessor::storedFirmwarePath(const std::string& value) {
    std::error_code error;
    auto path = std::filesystem::absolute(std::filesystem::path(value), error);
    if (error) {
        return {};
    }
    return path.lexically_normal();
}

bool GatewayProcessor::firmwareDirectoryExists(const std::filesystem::path& directory) {
    std::error_code error;
    if (std::filesystem::exists(directory, error)) {
        return true;
    }
    if (error) {
        throw std::filesystem::filesystem_error("inspect firmware directory", directory, error);
    }
    return false;
}

common::EdgeFirmwarePort firmwarePort() {
    return common::EdgeFirmwarePort{
        .scheduleFirmwareCleanup = &GatewayProcessor::requestFirmwareCleanup<ruvia::context>,
    };
}

} // namespace service::edge::gateway
