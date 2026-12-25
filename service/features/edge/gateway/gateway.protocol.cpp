#include "service/features/edge/gateway/gateway.protocol.h"

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <utility>

#include "service/common/edge/edge.message.h"
#include "service/common/types/uuid.h"

namespace service::edge::gateway {

GatewayProtocol::Session GatewayProtocol::makeSession(std::string nodeId, std::string_view platformId, std::uint64_t epoch) {
    Session result;
    result.nodeId = std::move(nodeId);
    (void)service::common::uuidBytes(result.nodeId, result.nodeBytes);
    std::memcpy(result.platformBytes.data(), platformId.data(), result.platformBytes.size());
    result.epoch = epoch;
    return result;
}

bool GatewayProtocol::validInbound(const pb::Envelope& input, const Session& session) {
    if (input.protocol_version() != service::message::edge::kProtocolVersion ||
        input.node_id().size() != 16 || input.platform_id().size() != 16 ||
        input.session_epoch() != session.epoch ||
        input.sequence() <= session.inboundSequence ||
        input.node_id() != protocol::bytes(session.nodeBytes.data(), 16) ||
        input.platform_id() != protocol::bytes(session.platformBytes.data(), 16)) {
        return false;
    }
    if (input.has_telemetry_batch()) {
        return !telemetryRecordId(input).empty();
    }
    return input.payload_case() != pb::Envelope::kHeartbeat ||
        (input.heartbeat().has_nonce() && input.heartbeat().nonce() != 0);
}

std::string_view GatewayProtocol::telemetryRecordId(const pb::Envelope& input) {
    if (!input.has_telemetry_batch() || input.telemetry_batch().records_size() != 1) {
        return {};
    }
    const auto& id = input.telemetry_batch().records(0).record_id();
    return id.size() == 16 ? std::string_view(id) : std::string_view{};
}

void GatewayProtocol::trackControl(Session& session, const pb::Envelope& request, std::uint64_t now) {
    const std::string* id;
    pb::Envelope::PayloadCase reply;
    if (request.has_log_request()) {
        id = &request.log_request().request_id();
        reply = pb::Envelope::kLogResult;
    } else if (request.has_log_level_request()) {
        id = &request.log_level_request().request_id();
        reply = pb::Envelope::kLogLevelResult;
    } else if (request.has_modbus_gateway_request()) {
        id = &request.modbus_gateway_request().request_id();
        reply = pb::Envelope::kModbusGatewayResult;
    } else {
        return;
    }
    if (id->size() != 16) {
        throw std::runtime_error("invalid edge control request ID");
    }
    std::erase_if(session.controls, [now](const auto& entry) {
        return entry.second.deadline <= now;
    });
    if (session.controls.size() >= kMaxOutboundFrames) {
        throw std::runtime_error("edge control reply window overflow");
    }
    const auto deadline = static_cast<std::uint64_t>(request.created_at_ms()) + 10000;
    if (!session.controls.try_emplace(*id, Session::PendingControl{ reply, deadline }).second) {
        throw std::runtime_error("duplicate edge control request");
    }
}

GatewayProtocol::Admission GatewayProtocol::admit(Session& session, const pb::Envelope& input, std::uint64_t now) {
    const auto control = [&](const std::string& id) {
        const auto found = session.controls.find(id);
        if (found == session.controls.end() || found->second.reply != input.payload_case()) {
            return Admission::Ignore;
        }
        const bool timely = now < found->second.deadline;
        session.controls.erase(found);
        return timely ? Admission::Process : Admission::Ignore;
    };
    switch (input.payload_case()) {
        case pb::Envelope::kLogResult:
            return control(input.log_result().request_id());
        case pb::Envelope::kLogLevelResult:
            return control(input.log_level_result().request_id());
        case pb::Envelope::kModbusGatewayResult:
            return control(input.modbus_gateway_result().request_id());
        default:
            break;
    }
    constexpr std::uint64_t retryAckIntervalMs = 1000;
    const auto recordId = telemetryRecordId(input);
    if (recordId.empty()) {
        return Admission::Process;
    }
    auto& receipts = session.telemetryReceipts;
    if (const auto found = std::ranges::find(receipts, recordId, &TelemetryReceipt::recordId); found != receipts.end()) {
        if (!found->acknowledgedAtMs || now - *found->acknowledgedAtMs < retryAckIntervalMs) {
            return Admission::Ignore;
        }
        found->acknowledgedAtMs = now;
        return Admission::Acknowledge;
    }
    receipts.push_back({ std::string(recordId), std::nullopt });
    return Admission::Process;
}

void GatewayProtocol::commitTelemetry(Session& session, std::string_view recordId, std::uint64_t now) {
    auto& receipts = session.telemetryReceipts;
    const auto acknowledged = [](const TelemetryReceipt& receipt) {
        return receipt.acknowledgedAtMs.has_value();
    };
    // 在途记录必须保留到提交，只淘汰最早确认的回执。
    if (static_cast<std::size_t>(std::ranges::count_if(receipts, acknowledged)) >= kTelemetryReceipts) {
        receipts.erase(std::ranges::find_if(receipts, acknowledged));
    }
    if (const auto found = std::ranges::find(receipts, recordId, &TelemetryReceipt::recordId); found != receipts.end()) {
        found->acknowledgedAtMs = now;
    }
}

std::string GatewayProtocol::serialize(const pb::Envelope& envelope) {
    auto wire = protocol::encode(envelope);
    if (wire.empty()) {
        throw std::runtime_error("edge envelope encode failed");
    }
    return wire;
}

void GatewayProtocol::enqueue(Session& session, const pb::Envelope& envelope) {
    if (session.outbound.size() >= kMaxOutboundFrames) {
        throw std::runtime_error("edge outbound queue overflow");
    }
    const bool needsDbTime = envelope.has_heartbeat_ack() && envelope.heartbeat_ack().has_nonce();
    session.outbound.push_back({ serialize(envelope), needsDbTime });
}

std::optional<GatewayProtocol::Session::OutboundFrame> GatewayProtocol::nextOutboundFrame(Session& session) {
    if (session.outbound.empty()) {
        return std::nullopt;
    }
    auto frame = std::move(session.outbound.front());
    session.outbound.pop_front();
    return frame;
}

GatewayProtocol::Session GatewayProtocol::approveSession(const Session& pending, std::string nodeId, std::uint64_t epoch) {
    auto approved = makeSession(
        std::move(nodeId),
        std::string_view(reinterpret_cast<const char*>(pending.platformBytes.data()), pending.platformBytes.size()),
        epoch
    );
    approved.pendingSequence = pending.inboundSequence;
    approved.activeRevision = pending.activeRevision;
    return approved;
}

void GatewayProtocol::bindQueuedEnvelope(Session& session, pb::Envelope& envelope) {
    protocol::bindSession(
        envelope,
        protocol::bytes(session.platformBytes.data(), session.platformBytes.size()),
        protocol::bytes(session.nodeBytes.data(), session.nodeBytes.size()),
        session.epoch,
        ++session.outboundSequence
    );
}

bool GatewayProtocol::decodeHello(std::string_view wire, pb::Envelope& input) {
    return protocol::decode(wire, input) && validHello(input);
}

bool GatewayProtocol::decodePendingHeartbeat(std::string_view wire, pb::Envelope& input, const Session& session) {
    return protocol::decode(wire, input) && validPendingHeartbeat(input, session);
}

GatewayProtocol::Inbound GatewayProtocol::decodeInbound(std::string_view wire, pb::Envelope& input, Session& session) {
    if (!protocol::decode(wire, input)) {
        return Inbound::Reject;
    }
    // HelloAck 与节点已发出的待审批心跳可能交错。仅首帧允许丢弃一次，不进入正式会话。
    if (session.pendingSequence) {
        const auto previous = *session.pendingSequence;
        session.pendingSequence.reset();
        if (input.sequence() > previous && validPendingHeartbeat(input, session)) {
            return Inbound::IgnorePendingHeartbeat;
        }
    }
    if (!validInbound(input, session)) {
        return Inbound::Reject;
    }
    session.inboundSequence = input.sequence();
    return Inbound::Accept;
}

bool GatewayProtocol::validHello(const pb::Envelope& input) {
    return protocol::supportsProtocolVersion(input.protocol_version()) &&
        input.payload_case() == pb::Envelope::kHello &&
        protocol::validSessionPlatformId(input.platform_id()) &&
        protocol::validImei(input.hello().imei());
}

bool GatewayProtocol::validPendingHeartbeat(const pb::Envelope& input, const Session& session) {
    return input.protocol_version() == service::message::edge::kProtocolVersion &&
        input.payload_case() == pb::Envelope::kHeartbeat &&
        input.heartbeat().has_nonce() && input.heartbeat().nonce() != 0 &&
        input.node_id().empty() && input.session_epoch() == 0 &&
        input.sequence() > session.inboundSequence &&
        input.platform_id() == protocol::bytes(session.platformBytes.data(), session.platformBytes.size());
}

void GatewayProtocol::stampEnvelope(Session& session, pb::Envelope& envelope, std::string_view messageId, std::int64_t now) {
    if (const auto id = ruvia::uuid::try_parse(messageId)) {
        envelope.set_message_id(id->bytes().data(), id->bytes().size());
    }
    envelope.set_created_at_ms(now);
    envelope.set_protocol_version(service::message::edge::kProtocolVersion);
    envelope.set_session_epoch(session.epoch);
    envelope.set_sequence(++session.outboundSequence);
    envelope.set_platform_id(protocol::bytes(session.platformBytes.data(), session.platformBytes.size()));
    if (const auto id = ruvia::uuid::try_parse(session.nodeId)) {
        envelope.set_node_id(id->bytes().data(), id->bytes().size());
    }
}

void GatewayProtocol::enrollmentPending(pb::Envelope& reply) {
    reply.mutable_enrollment_pending()->set_code("pending");
    reply.mutable_enrollment_pending()->set_message("registration pending approval");
}

void GatewayProtocol::helloAcknowledgement(const Session& session, const pb::Envelope& input, pb::Envelope& reply, std::int64_t now) {
    auto* ack = reply.mutable_hello_ack();
    ack->set_assigned_node_id(protocol::bytes(session.nodeBytes.data(), session.nodeBytes.size()));
    ack->set_session_epoch(session.epoch);
    ack->set_negotiated_protocol_version(service::message::edge::kProtocolVersion);
    ack->set_raw_telemetry(input.hello().supports_raw_telemetry());
    ack->set_external_io(input.hello().supports_external_io() && input.hello().supports_external_io_milliamps() && input.hello().supports_raw_telemetry());
    ack->set_node_io(ack->external_io() && input.hello().supports_node_io());
    ack->set_heartbeat_interval_sec(900);
    ack->set_max_message_size(static_cast<std::uint32_t>(service::message::edge::kMaxMessageSize));
    ack->set_platform_time_ms(now);
}

bool GatewayProtocol::acknowledgePayload(Session& session, const pb::Envelope& input, pb::Envelope& reply, std::int64_t now) {
    switch (input.payload_case()) {
        case pb::Envelope::kHeartbeat: {
            auto* ack = reply.mutable_heartbeat_ack();
            ack->set_platform_time_ms(now);
            if (input.heartbeat().has_nonce()) {
                ack->set_nonce(input.heartbeat().nonce());
            }
            ack->set_request_capability_report(!session.capabilitySeen);
            ack->set_request_device_status(
                input.heartbeat().managed_device_count() > 0 && !session.deviceStatusSeen
            );
            if (input.heartbeat().has_tcp_traffic()) {
                ack->set_traffic_sample_id(input.heartbeat().tcp_traffic().sample_id());
            }
            if (input.heartbeat().has_vpn_traffic()) {
                ack->set_vpn_traffic_sample_id(input.heartbeat().vpn_traffic().sample_id());
            }
            return true;
        }
        case pb::Envelope::kCapabilityReport:
            session.capabilitySeen = true;
            return false;
        case pb::Envelope::kDeviceStatusReport:
            session.deviceStatusSeen = true;
            return false;
        case pb::Envelope::kConfigApplied:
            session.deviceStatusSeen = false;
            return false;
        case pb::Envelope::kTelemetryBatch: {
            const auto recordId = telemetryRecordId(input);
            if (recordId.empty()) {
                return false;
            }
            reply.mutable_telemetry_ack()->add_accepted_record_ids(std::string(recordId));
            return true;
        }
        case pb::Envelope::kRawPacket:
            if (input.raw_packet().packet_id().size() != 16) {
                return false;
            }
            reply.mutable_raw_packet_ack()->set_packet_id(input.raw_packet().packet_id());
            return true;
        case pb::Envelope::kCommandResult:
            if (input.command_result().command_id().size() != 16) {
                return false;
            }
            reply.mutable_command_result_ack()->set_command_id(input.command_result().command_id());
            return true;
        case pb::Envelope::kPing:
            // Deployed terminal firmware also uses nonce zero for liveness.
            reply.mutable_pong()->set_nonce(input.ping().nonce());
            return true;
        default:
            return false;
    }
}

std::chrono::milliseconds GatewayProtocol::commandInFlightTimeout(std::uint32_t timeoutMs) noexcept {
    const auto clamped = std::clamp<std::uint32_t>(timeoutMs == 0 ? 5000U : timeoutMs, 1000U, 15000U);
    return std::chrono::milliseconds(clamped + 2000U);
}

bool GatewayProtocol::completesInFlightCommand(const pb::Envelope& input, std::string_view inFlightCommandId) noexcept {
    return !inFlightCommandId.empty() && input.has_command_result() &&
        input.command_result().command_id() == inFlightCommandId &&
        protocol::persistableCommandResult(
            input.command_result().state(),
            input.command_result().write_ack_missing()
        );
}

} // namespace service::edge::gateway
