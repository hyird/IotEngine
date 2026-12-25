#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <string>
#include <string_view>

#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/gateway/gateway.types.h"

namespace service::edge::gateway {

class GatewayProtocol final {
  public:
    static constexpr std::size_t kMaxOutboundFrames = 512;
    // 已确认记录的回执数量。确认丢失时节点很快重传，只需覆盖最近的记录。
    static constexpr std::size_t kTelemetryReceipts = 64;

    // 一条已收到的记录；尚未提交时没有确认时间。
    struct TelemetryReceipt {
        std::string recordId;
        std::optional<std::uint64_t> acknowledgedAtMs;
    };

    struct Session {
        std::string nodeId;
        std::array<std::uint8_t, 16> nodeBytes{};
        std::array<std::uint8_t, 16> platformBytes{};
        std::uint64_t epoch{};
        std::uint64_t inboundSequence{};
        std::optional<std::uint64_t> pendingSequence;
        std::uint64_t outboundSequence{};
        std::uint64_t activeRevision{};

        struct OutboundFrame {
            std::string wire;
            bool needsDatabaseTime{ false };
        };

        std::deque<OutboundFrame> outbound;
        std::deque<TelemetryReceipt> telemetryReceipts;

        struct PendingControl {
            pb::Envelope::PayloadCase reply;
            std::uint64_t deadline;
        };

        std::map<std::string, PendingControl, std::less<>> controls;
        gateway::FirmwareTransfer firmwareTransfer;
        bool capabilitySeen{};
        bool deviceStatusSeen{};
    };

    static Session makeSession(std::string nodeId, std::string_view platformId, std::uint64_t epoch);
    static bool validInbound(const pb::Envelope& input, const Session& session);

    enum class Admission { Process,     // 首次收到，处理完成后确认
                           Acknowledge, // 已提交，确认可能丢失，重新确认
                           Ignore };    // 仍在提交，或刚确认过

    // 短控制只有交给本连接发送后才能接收一次相应类型的结果。
    static void trackControl(Session& session, const pb::Envelope& request, std::uint64_t now);
    static Admission admit(Session& session, const pb::Envelope& input, std::uint64_t now);
    // 记录已提交，此后重传直接重新确认。
    static void commitTelemetry(Session& session, std::string_view recordId, std::uint64_t now);
    static std::string_view telemetryRecordId(const pb::Envelope& input);
    static std::string serialize(const pb::Envelope& envelope);
    static void enqueue(Session& session, const pb::Envelope& envelope);
    static std::optional<Session::OutboundFrame> nextOutboundFrame(Session& session);
    static Session approveSession(const Session& pending, std::string nodeId, std::uint64_t epoch);
    static void bindQueuedEnvelope(Session& session, pb::Envelope& envelope);
    static bool decodeHello(std::string_view wire, pb::Envelope& input);
    static bool decodePendingHeartbeat(std::string_view wire, pb::Envelope& input, const Session& session);
    enum class Inbound { Accept,
                         IgnorePendingHeartbeat,
                         Reject };
    static Inbound decodeInbound(std::string_view wire, pb::Envelope& input, Session& session);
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
