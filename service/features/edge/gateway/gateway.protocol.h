#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <deque>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "service/common/message_edge.h"
#include "service/common/uuid.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/gateway/gateway.types.h"

namespace service::edge::gateway {

class GatewayProtocol final {
  public:
    static constexpr std::size_t kMaxOutboundFrames = 512;

    struct TelemetryReceipt {
        std::array<std::uint8_t, 16> recordId{};
        std::uint64_t acknowledgedAtMs{};
        bool occupied{};
    };

    struct Session {
        std::string nodeId;
        std::array<std::uint8_t, 16> nodeBytes{};
        std::array<std::uint8_t, 16> platformBytes{};
        std::size_t workerIndex{};
        std::uint64_t epoch{};
        std::uint64_t inboundSequence{};
        std::uint64_t outboundSequence{};
        std::uint64_t configSentAtMs{};

        struct OutboundFrame {
            std::string wire;
            bool needsDatabaseTime{ false };
        };

        std::deque<OutboundFrame> outbound;
        std::array<TelemetryReceipt, 64> telemetryReceipts{};
        std::size_t nextTelemetryReceipt{};
        gateway::FirmwareTransfer firmwareTransfer;
        bool capabilitySeen{};
        bool deviceStatusSeen{};
    };

    static Session makeSession(std::string nodeId, std::string_view platformId, std::size_t workerIndex, std::uint64_t epoch) {
        Session result;
        result.nodeId = std::move(nodeId);
        result.workerIndex = workerIndex;
        service::common::uuidBytes(result.nodeId, result.nodeBytes);
        std::memcpy(result.platformBytes.data(), platformId.data(), result.platformBytes.size());
        result.epoch = epoch;
        return result;
    }

    static bool validInbound(const pb::Envelope& input, const Session& session) {
        if (input.protocol_version() != service::message::edge::kProtocolVersion ||
            input.node_id().size() != 16 || input.platform_id().size() != 16 ||
            input.session_epoch() != session.epoch ||
            input.sequence() <= session.inboundSequence ||
            input.node_id() != protocol::bytes(session.nodeBytes.data(), 16) ||
            input.platform_id() != protocol::bytes(session.platformBytes.data(), 16)) {
            return false;
        }
        return input.payload_case() != pb::Envelope::kHeartbeat ||
            (input.heartbeat().has_nonce() && input.heartbeat().nonce() != 0);
    }

    struct TelemetryDecision {
        bool publish{ true };
        bool acknowledge{ true };
    };

    static TelemetryDecision telemetryDecision(Session& session, const pb::Envelope& input, std::uint64_t now) {
        if (input.payload_case() != pb::Envelope::kTelemetryBatch ||
            input.telemetry_batch().records().empty() ||
            input.telemetry_batch().records(0).record_id().size() != 16) {
            return {};
        }
        constexpr std::uint64_t retryAckIntervalMs = 1000;
        const auto recordId = input.telemetry_batch().records(0).record_id();
        for (auto& receipt : session.telemetryReceipts) {
            if (!receipt.occupied ||
                std::memcmp(receipt.recordId.data(), recordId.data(), 16) != 0) {
                continue;
            }
            if (now - receipt.acknowledgedAtMs < retryAckIntervalMs) {
                return { .publish = false, .acknowledge = false };
            }
            receipt.acknowledgedAtMs = now;
            return { .publish = false, .acknowledge = true };
        }
        auto& receipt = session.telemetryReceipts[session.nextTelemetryReceipt];
        std::memcpy(receipt.recordId.data(), recordId.data(), 16);
        receipt.acknowledgedAtMs = now;
        receipt.occupied = true;
        session.nextTelemetryReceipt =
            (session.nextTelemetryReceipt + 1) % session.telemetryReceipts.size();
        return {};
    }

    static std::string serialize(const pb::Envelope& envelope) {
        auto wire = protocol::encode(envelope);
        if (wire.empty()) {
            throw std::runtime_error("edge envelope encode failed");
        }
        return wire;
    }

    static void enqueue(Session& session, const pb::Envelope& envelope) {
        if (session.outbound.size() >= kMaxOutboundFrames) {
            throw std::runtime_error("edge outbound queue overflow");
        }
        const bool needsDbTime = envelope.has_heartbeat_ack() && envelope.heartbeat_ack().has_nonce();
        session.outbound.push_back({ serialize(envelope), needsDbTime });
    }

    static std::optional<Session::OutboundFrame> nextOutboundFrame(Session& session) {
        if (session.outbound.empty()) {
            return std::nullopt;
        }
        auto frame = std::move(session.outbound.front());
        session.outbound.pop_front();
        return frame;
    }

    static Session approveSession(const Session& pending, std::string nodeId, std::uint64_t epoch) {
        return makeSession(
            std::move(nodeId),
            std::string_view(reinterpret_cast<const char*>(pending.platformBytes.data()), pending.platformBytes.size()),
            pending.workerIndex,
            epoch
        );
    }

    static void bindQueuedEnvelope(Session& session, pb::Envelope& envelope) {
        protocol::bindSession(
            envelope,
            protocol::bytes(session.platformBytes.data(), session.platformBytes.size()),
            protocol::bytes(session.nodeBytes.data(), session.nodeBytes.size()),
            session.epoch,
            ++session.outboundSequence
        );
    }

    static bool decodeHello(std::string_view wire, pb::Envelope& input) {
        return protocol::decode(wire, input) && validHello(input);
    }

    static bool decodePendingHeartbeat(std::string_view wire, pb::Envelope& input, const Session& session) {
        return protocol::decode(wire, input) && validPendingHeartbeat(input, session);
    }

    static bool decodeInbound(std::string_view wire, pb::Envelope& input, const Session& session) {
        return protocol::decode(wire, input) && validInbound(input, session);
    }

    static bool validHello(const pb::Envelope& input) {
        return protocol::supportsProtocolVersion(input.protocol_version()) &&
            input.payload_case() == pb::Envelope::kHello &&
            protocol::validSessionPlatformId(input.platform_id()) &&
            protocol::validImei(input.hello().imei());
    }

    static bool validPendingHeartbeat(const pb::Envelope& input, const Session& session) {
        return input.protocol_version() == service::message::edge::kProtocolVersion &&
            input.payload_case() == pb::Envelope::kHeartbeat &&
            input.heartbeat().has_nonce() && input.heartbeat().nonce() != 0 &&
            input.node_id().empty() && input.session_epoch() == 0 &&
            input.sequence() > session.inboundSequence &&
            input.platform_id() == protocol::bytes(session.platformBytes.data(), session.platformBytes.size());
    }

    static void stampEnvelope(Session& session, pb::Envelope& envelope, std::string_view messageId, std::int64_t now) {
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

    static void enrollmentPending(pb::Envelope& reply) {
        reply.mutable_enrollment_pending()->set_code("pending");
        reply.mutable_enrollment_pending()->set_message("registration pending approval");
    }

    static void helloAcknowledgement(const Session& session, const pb::Envelope& input, pb::Envelope& reply, std::int64_t now) {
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

    // Builds only the protocol payload. The driver stamps headers after this
    // returns true, so payloads with no response never consume a sequence number.
    static bool acknowledgePayload(Session& session, const pb::Envelope& input, pb::Envelope& reply, std::int64_t now) {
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
                auto* ack = reply.mutable_telemetry_ack();
                for (const auto& record : input.telemetry_batch().records()) {
                    if (record.record_id().size() == 16) {
                        ack->add_accepted_record_ids(record.record_id());
                        break;
                    }
                }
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

    static std::chrono::milliseconds commandInFlightTimeout(std::uint32_t timeoutMs) noexcept {
        const auto clamped = std::clamp<std::uint32_t>(timeoutMs == 0 ? 5000U : timeoutMs, 1000U, 15000U);
        return std::chrono::milliseconds(clamped + 2000U);
    }

    static bool completesInFlightCommand(const pb::Envelope& input, std::string_view inFlightCommandId) noexcept {
        return !inFlightCommandId.empty() && input.has_command_result() &&
            input.command_result().command_id() == inFlightCommandId &&
            protocol::persistableCommandResult(
                input.command_result().state(),
                input.command_result().write_ack_missing()
            );
    }
};

} // namespace service::edge::gateway
