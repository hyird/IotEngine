#include "service/features/edge/gateway/gateway.processor.h"

#include <algorithm>
#include <cstring>
#include <fstream>
#include <span>
#include <stdexcept>
#include <system_error>

#include <ruvia/blocking_pool.h>
#include <ruvia/crypto.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/timeout_duration.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/edge/edge.message.h"
#include "service/common/live/change.port.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/gateway/gateway.entity.h"
#include "service/features/edge/node_snapshot/node_snapshot.processor.h"
#include "service/features/edge/projection/projection.processor.h"
#include "service/features/edge/serial_debug/serial_debug.processor.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/terminal/terminal.processor.h"
#include "service/features/packet_log/packet_log.processor.h"
#include "service/infra/redis/commands.h"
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
    message::ReportPtr parsed;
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
        parsed = protocol::TelemetryValues::telemetry(decoded);
    }
    const auto nodeName = link->is_null<"node_name">() ? std::string_view{} : std::string_view(link->get<"node_name">());
    co_await packet_log::DebugPacketProcessor::recordPacket(redis(c), c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, c.worker_state<service::common::UuidV7State>(), linkId, deviceId, packet.direction(), "edge", packet.client_address(), std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(packet.payload().data()), packet.payload().size()), packet.observed_at_ms(), captureLink, captureDevice, std::string(nodeId) + ":" + service::common::uuidText(packet.packet_id()), packet.status(), packet.reason(), parsed.get(), packet.reply_to_packet_id().size() == 16 ? std::string(nodeId) + ":" + service::common::uuidText(packet.reply_to_packet_id()) : std::string{}, packet.has_parsed_value(), packet.payload_offset(), acquisitionId, nodeId, nodeName);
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
    using Operation = service::command::entities::CommandOperationEntity;
    const auto deadline = Operation::column<"deadline">().to_expr();
    auto claimBuilder = db(context).repository<Operation>().update_builder();
    claimBuilder.set(Operation::column<"sent_at">().set_now())
        .where(Operation::column<"id">().to_expr() == ruvia::db_expr::value(operationId).cast(ruvia::db_data_type::uuid))
        .and_where(Operation::column<"node_id">().to_expr() == ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid))
        .and_where(Operation::column<"sent_at">().is_null())
        .and_where(deadline > ruvia::db_expr::now())
        .and_where(Operation::column<"status">().in({ "DISPATCHING", "AWAITING_RESULT" }))
        .returning({ { "deadline_ms", epochMilliseconds(deadline) } });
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

GatewayProcessor::ConnectionRegistration::ConnectionRegistration(ruvia::upgraded_context& context, const ConnectionIdentity& identity)
    : dispatcher_(context.worker_state<SessionDispatcher>()), identity_(identity) {}

ruvia::task<void> GatewayProcessor::ConnectionRegistration::bind(ruvia::upgraded_context& context, SessionCallbacks callbacks) {
    // 两次 Hello 的数据库采样、发送和注册可能以任意顺序完成。只有当前租约才能替换已登记的接收者。
    std::uint64_t predecessor{};
    while ((predecessor = dispatcher_.tryRegisterSession(identity_.nodeId, identity_.epoch, std::move(callbacks), predecessor)) != 0) {
        if (!co_await GatewayProcessor::renewSession(context, identity_)) {
            throw std::runtime_error("edge session superseded during hello");
        }
    }
}

GatewayProcessor::ConnectionRegistration::~ConnectionRegistration() {
    dispatcher_.unregisterSession(identity_.nodeId, identity_.epoch);
}

ruvia::task<Enrollment> GatewayProcessor::acceptHello(ruvia::upgraded_context& c, const pb::Hello& hello) {
    co_await projection::NodeSnapshotProjection::saveHello(c, hello, service::message::utcNowMilliseconds());
    co_return co_await loadEnrollment(c, hello.imei());
}

ConnectionIdentity GatewayProcessor::connectionIdentity(ruvia::upgraded_context& c, std::string nodeId, std::uint64_t epoch) {
    const auto& worker = c.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    auto sessionKey = message::edge::sessionKey(nodeId);
    return { std::move(nodeId), epoch, worker.index, session_state::value(epoch, worker.index, worker.instanceId), std::move(sessionKey) };
}

ruvia::task<void> GatewayProcessor::openSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity) {
    co_await session_state::claim(ruvia::redis(c), c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, identity.nodeId, identity.lease);
    c.worker_state<common::ChangePort>().sessionOpened();
}

ruvia::task<bool> GatewayProcessor::renewSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity) {
    co_return co_await session_state::refresh(ruvia::redis(c), c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, identity.nodeId, identity.lease);
}

ruvia::task<void> GatewayProcessor::closeSession(ruvia::upgraded_context& c, const ConnectionIdentity& identity) {
    co_await session_state::release(ruvia::redis(c), c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, identity.nodeId, identity.lease);
}

ruvia::task<projection::Projected> GatewayProcessor::acceptPayload(
    ruvia::upgraded_context& c,
    const ConnectionIdentity& identity,
    acquisition::NodeAcquisition& node,
    const pb::Envelope& input,
    bool capabilitySeen,
    std::uint64_t configSentAtMs
) {
    using projection::EdgeProjector;
    const terminal_state::ConnectionIdentity terminalIdentity{
        identity.nodeId,
        identity.epoch,
        identity.workerIndex
    };
    switch (input.payload_case()) {
        case pb::Envelope::kHeartbeat: {
            constexpr std::uint64_t retryIntervalMs = 30000;
            (void)co_await EdgeProjector::project(c, identity, node, input);
            if (capabilitySeen && (configSentAtMs == 0 || service::message::utcNowMilliseconds() - configSentAtMs >= retryIntervalMs)) {
                co_await EdgeProjector::recoverConfiguration(c, node);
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
                identity.lease,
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
            co_return co_await EdgeProjector::project(c, identity, node, input);
    }
    co_return projection::Projected{};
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
    static const ruvia::redis_script script{ kTakeQueuedScript };
    const std::string_view keys[]{ identity.sessionKey, key };
    const std::string_view args[]{ identity.lease };
    auto wire = co_await ruvia::redis(c).eval_script(script, keys, args);
    if (wire.is_null()) {
        co_return std::nullopt;
    }
    if (wire.is_integer()) {
        throw std::runtime_error("edge session superseded before queue drain");
    }
    if (!wire.is_string()) {
        infra::redis::throwReplyError("take edge task", wire);
    }
    QueuedEnvelope result{ std::move(wire).take_string() };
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
        common::changed(c, message::live::topic::kEdge, identity.nodeId);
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
        common::changed(c, message::live::topic::kEdgeIo, identity.nodeId);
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
    std::string_view nodeId,
    std::string_view key,
    const QueuedEnvelope& item
) {
    // Physical commands cannot be replayed after claiming transmission;
    // serial requests belong to a short-lived session. Other tasks retain
    // their existing reconnect/retry contract and original unbound bytes.
    if (!item.envelope.has_command_request() && !item.envelope.has_serial_debug_request()) {
        // 新会话可能已完成首次排空。
        (void)co_await dispatch::writeQueue(c, nodeId, ruvia::redis(c).lpush(key, item.wire));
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

ruvia::task<Enrollment> GatewayProcessor::loadEnrollment(ruvia::upgraded_context& c, std::string_view imei) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    auto query = db(c).repository<Node>().query_builder();
    query.select({ Node::column<"id">().select(), Node::column<"enrollment_status">().select() })
        .where(Node::column<"platform_id">() == std::string_view(c.worker_state<service::edge::config::PlatformIdentity>().id))
        .and_where(Node::column<"imei">() == imei);
    const auto row = co_await query.get_first();
    if (!row) {
        co_return Enrollment{};
    }
    co_return Enrollment{ row->get<"id">(), row->get<"enrollment_status">() == "approved" };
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

void FirmwareCleanup::schedule(std::chrono::milliseconds delay) {
    if (!delay_ || delay < *delay_) {
        delay_ = delay;
    }
}

bool FirmwareCleanup::expire(const std::string& storagePath, bool active, std::chrono::milliseconds age) {
    std::error_code error;
    auto path = std::filesystem::absolute(std::filesystem::path(storagePath), error).lexically_normal();
    if (error || !GatewayProcessor::managedFirmwareFile(path, directory_)) {
        return false;
    }
    if (!active) {
        if (age >= kFirmwareRetention && expired_.size() < kFirmwareCleanupBatch) {
            expired_.push_back(std::move(path));
            return true;
        }
        // 本批放不下的记录仍保护对应文件，提交后立即续批。
        schedule(std::max(std::chrono::milliseconds::zero(), kFirmwareRetention - age));
    }
    referenced_.insert(std::move(path));
    return false;
}

std::optional<std::chrono::milliseconds> FirmwareCleanup::sweep() {
    if (!std::filesystem::exists(directory_)) {
        return delay_;
    }
    for (const auto& path : expired_) {
        if (!referenced_.contains(path) && std::filesystem::is_regular_file(std::filesystem::symlink_status(path))) {
            std::filesystem::remove(path);
        }
    }
    if (delay_ == std::chrono::milliseconds::zero()) {
        return delay_;
    }
    // 新上传使用独立 UUID。未登记的文件从最后写入算保留期，不碰暂存文件和链接。
    const auto now = std::filesystem::file_time_type::clock::now();
    std::size_t removed = 0;
    for (const auto& entry : std::filesystem::directory_iterator(directory_)) {
        const auto& path = entry.path();
        if (!GatewayProcessor::managedFirmwareFile(path, directory_) || referenced_.contains(path) ||
            !std::filesystem::is_regular_file(entry.symlink_status())) {
            continue;
        }
        const auto remaining = entry.last_write_time() + kFirmwareRetention - now;
        if (remaining > decltype(remaining)::zero()) {
            schedule(ruvia::ceil_milliseconds(remaining));
        } else if (removed == kFirmwareCleanupBatch) {
            return std::chrono::milliseconds::zero();
        } else {
            std::filesystem::remove(path);
            ++removed;
        }
    }
    return delay_;
}

ruvia::task<std::optional<std::chrono::milliseconds>> GatewayProcessor::cleanupFirmwares(
    ruvia::web_worker_context& context,
    const std::filesystem::path& directory
) {
    FirmwareCleanup cleanup(directory);
    co_await db(context).in_transaction([&cleanup](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        // 上传和复用也在这把事务锁下登记任务，取锁后再读引用，不能使用锁前的快照。
        co_await ruvia::pg_transaction(transaction).advisory_lock(message::lock::kFirmwareStorageClass, message::lock::kFirmwareStorageObject);
        using Firmware = edge_node::entities::EdgeFirmwareEntity;
        using Task = edge_node::entities::EdgeTaskEntity;
        using Expr = ruvia::db_expr;
        const auto id = Firmware::column<"id">("firmware").to_expr().cast(ruvia::db_data_type::text);
        const auto active = ruvia::pg_expr::filter(Expr::count(Task::column<"id">("task").to_expr()), Task::column<"status">("task").not_in({ "succeeded", "failed" }));
        const auto lastUse = (Expr::max)(Expr::coalesce({ Task::column<"completed_at">("task").to_expr(), Task::column<"updated_at">("task").to_expr(), Task::column<"created_at">("task").to_expr() }));
        const auto age = epochMilliseconds(Expr::now() - Expr::greatest({ Firmware::column<"created_at">("firmware").to_expr(), lastUse }));
        auto query = transaction.repository<Firmware>().query_builder("firmware");
        query.select({ id.as("id"), Firmware::column<"storage_path">("firmware").select(), { "active_tasks", active }, { "age_ms", age } })
            .join<Task>(ruvia::db_join_type::left, "task", (Task::column<"task_type">("task") == "firmware") && (ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "firmware_id") == id))
            .group_by({ Firmware::column<"id">("firmware").to_expr() });
        const auto rows = co_await query.get_many<persistence::FirmwareCleanupSchedule>();
        std::vector<std::string_view> expired;
        for (const auto& row : rows) {
            if (cleanup.expire(row.get<"storage_path">(), row.get<"active_tasks">() != 0, std::chrono::milliseconds(row.get<"age_ms">()))) {
                expired.push_back(row.get<"id">());
            }
        }
        if (!expired.empty()) {
            auto removal = transaction.repository<Firmware>().delete_builder();
            removal.where(Firmware::column<"id">().in(expired));
            (void)co_await removal.execute();
        }
    });
    co_return (co_await ruvia::run_blocking_joined(
                   context.worker(),
                   [cleanup = std::move(cleanup)]() mutable {
                       return cleanup.sweep();
                   },
                   { .stop_token_ = context.stop_token() }
               ))
        .take_value();
}

} // namespace service::edge::gateway
