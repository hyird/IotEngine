#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/common/collector/protocol_task.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/types/uuid.h"
#include "service/features/collector/connection/connection_registry.h"
#include "service/features/collector/connection/route_index.h"
#include "service/features/collector/engine/engine.protocol.h"
#include "service/features/packet_log/packet_log.types.h"

namespace service::collector {

// 报文诊断只读当前协议快照和连接、路由身份，不复制它们的生命周期。
class CollectorPacketProcessor final {
  public:
    CollectorPacketProcessor(std::size_t workerIndex, const ProtocolEngine& engine, const ConnectionRegistry& connections, const RouteIndex& routes);

    [[nodiscard]] std::string_view protocolForLink(std::string_view linkId) const noexcept;

    [[nodiscard]] bool captureBytes() const noexcept;

    void discoveryRequested(const message::ProtocolTask& task) const;

    void discoveryUnavailable(const message::ProtocolTask& task) const;

    void broadcastStarted(const message::ProtocolTask& task, std::size_t targets) const;

    void broadcastTarget(const message::ProtocolTask& task, std::string_view connectionId, std::string_view childId) const;

    void discoveryStarted(const message::ProtocolTask& task) const;

    void ingressReceived(const IngressPacket& packet) const;

    void ingressDropped(const IngressPacket& packet) const;

    void connectionOpened(const ProtocolConnectionInfo& info) const;

    void connectionClosed(const ProtocolConnectionInfo& info, std::string_view reason) const;

    void staleConnection(const ProtocolConnectionInfo& info) const;

    void ingressRejected(const IngressPacket& packet) const;

    void ingressFailed(const IngressPacket& packet, std::string_view failure) const;

    void sending(const EgressLogContext& egress) const;

    void sent(const EgressLogContext& egress, bool success) const;

    void protocolClosed(const ProtocolAction& action) const;

    void deviceBound(const ProtocolAction& action) const;

    void parsed(const message::ParsedDeviceMessage& parsed, std::uint64_t sessionEpoch) const;

    void commandCompleted(const ProtocolAction& action, const message::ProtocolTask* task, bool success) const;

    void deadlineFired(std::string_view connectionId, std::uint64_t token) const;

    void deadlineUnresolved(std::string_view connectionId) const;

    static ruvia::task<void> completeAcquisition(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, const ProtocolAction& action);

    static ruvia::task<void> recordDebugPacket(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, service::common::UuidV7State& uuidState, const LinkDefinition& link, const DeviceDefinition* device, std::string_view direction, std::string_view address, std::span<const std::uint8_t> bytes, std::int64_t timestamp, bool deviceOnly, std::string_view eventId, std::string_view status, std::string_view reason, const message::PointReport* report, std::string_view replyToPacketId, std::string_view acquisitionId);

  private:
    [[nodiscard]] service::packet_log::Context ingressLogContext(const IngressPacket& packet, std::string_view deviceCodes = {}) const noexcept;

    [[nodiscard]] service::packet_log::Context connectionLogContext(const ProtocolConnectionInfo& info) const noexcept;

    [[nodiscard]] service::packet_log::Context taskLogContext(const message::ProtocolTask& task, std::string_view connectionId = {}) const noexcept;

    [[nodiscard]] service::packet_log::Context actionLogContext(const ProtocolAction& action, std::string_view operation = {}) const noexcept;

    [[nodiscard]] service::packet_log::Context parsedLogContext(const message::ParsedDeviceMessage& parsed, std::uint64_t sessionEpoch) const noexcept;

    [[nodiscard]] service::packet_log::Context egressLogContext(const EgressLogContext& egress) const noexcept;

    [[nodiscard]] static bool hasMarker(std::string_view value, std::string_view marker) noexcept;

    std::size_t workerIndex_;
    const ProtocolEngine& engine_;
    const ConnectionRegistry& connections_;
    const RouteIndex& routes_;
};

} // namespace service::collector
