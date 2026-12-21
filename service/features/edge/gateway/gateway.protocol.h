#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <string_view>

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

    static Session makeSession(std::string nodeId, std::string_view platformId, std::size_t workerIndex, std::uint64_t epoch);
    static bool validInbound(const pb::Envelope& input, const Session& session);

    struct TelemetryDecision {
        bool publish{ true };
        bool acknowledge{ true };
    };

    static TelemetryDecision telemetryDecision(Session& session, const pb::Envelope& input, std::uint64_t now);
    static std::string serialize(const pb::Envelope& envelope);
    static void enqueue(Session& session, const pb::Envelope& envelope);
    static std::optional<Session::OutboundFrame> nextOutboundFrame(Session& session);
    static Session approveSession(const Session& pending, std::string nodeId, std::uint64_t epoch);
    static void bindQueuedEnvelope(Session& session, pb::Envelope& envelope);
    static bool decodeHello(std::string_view wire, pb::Envelope& input);
    static bool decodePendingHeartbeat(std::string_view wire, pb::Envelope& input, const Session& session);
    static bool decodeInbound(std::string_view wire, pb::Envelope& input, const Session& session);
    static bool validHello(const pb::Envelope& input);
    static bool validPendingHeartbeat(const pb::Envelope& input, const Session& session);
    static void stampEnvelope(Session& session, pb::Envelope& envelope, std::string_view messageId, std::int64_t now);
    static void enrollmentPending(pb::Envelope& reply);
    static void helloAcknowledgement(const Session& session, const pb::Envelope& input, pb::Envelope& reply, std::int64_t now);

    // Builds only the protocol payload. The driver stamps headers after this
    // returns true, so payloads with no response never consume a sequence number.
    static bool acknowledgePayload(Session& session, const pb::Envelope& input, pb::Envelope& reply, std::int64_t now);
    static std::chrono::milliseconds commandInFlightTimeout(std::uint32_t timeoutMs) noexcept;
    static bool completesInFlightCommand(const pb::Envelope& input, std::string_view inFlightCommandId) noexcept;
};

} // namespace service::edge::gateway
