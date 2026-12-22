#include "service/features/collector/packet/packet.processor.h"

#include <exception>

#include "service/common/collector/protocol_task.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/types/uuid.h"
#include "service/features/packet_log/packet_log.processor.h"
#include "service/features/packet_log/packet_log.transport.h"
#include "service/utils/hex.h"
#include "service/utils/log.h"

namespace service::collector {

CollectorPacketProcessor::CollectorPacketProcessor(std::size_t workerIndex, const std::shared_ptr<const RuntimeSnapshot>& snapshot, const std::map<std::string, ProtocolConnectionInfo, std::less<>>& connections, const std::map<std::string, std::set<std::string>, std::less<>>& routes)
    : workerIndex_(workerIndex), loadedSnapshot_(snapshot),
      networkConnections_(connections), routes_(routes) {}

const LinkDefinition* CollectorPacketProcessor::findLink(std::string_view linkId) const noexcept {
    return loadedSnapshot_ ? loadedSnapshot_->findLink(linkId) : nullptr;
}

std::string_view CollectorPacketProcessor::protocolForLink(std::string_view linkId) const noexcept {
    const auto* link = findLink(linkId);
    return link ? std::string_view(link->protocol) : std::string_view{};
}

std::string CollectorPacketProcessor::deviceCodesForConnection(std::string_view connectionId) const {
    const auto current = routes_.find(connectionId);
    if (current == routes_.end()) {
        return {};
    }
    std::string result;
    for (const auto& deviceCode : current->second) {
        if (!result.empty()) {
            result.push_back(',');
        }
        result += deviceCode;
    }
    return result;
}

bool CollectorPacketProcessor::captureBytes() const noexcept {
    return packet_log::enabled(packet_log::Level::Debug);
}

void CollectorPacketProcessor::discoveryRequested(const message::ProtocolTask& task) const {
    if (task.kind != "discovery" || !packet_log::enabled(packet_log::Level::Info)) {
        return;
    }
    const auto payload = utils::fromHex(task.payload);
    packet_log::write(packet_log::Level::Info, "DISCOVERY_REQUEST", taskLogContext(task), payload);
}

void CollectorPacketProcessor::discoveryUnavailable(const message::ProtocolTask& task) const {
    packet_log::write(packet_log::Level::Warn, "DISCOVERY_FAILED", taskLogContext(task), {}, "discovery_no_connections");
}

void CollectorPacketProcessor::broadcastStarted(const message::ProtocolTask& task, std::size_t targets) const {
    const auto reason = "targets=" + std::to_string(targets);
    packet_log::write(packet_log::Level::Info, "BROADCAST_START", taskLogContext(task), {}, reason);
}

void CollectorPacketProcessor::broadcastTarget(const message::ProtocolTask& task, std::string_view connectionId, std::string_view childId) const {
    auto context = taskLogContext(task, connectionId);
    context.causationId = task.messageId;
    context.messageId = childId;
    packet_log::write(packet_log::Level::Debug, "BROADCAST_TARGET", context);
}

void CollectorPacketProcessor::discoveryStarted(const message::ProtocolTask& task) const {
    if (task.kind == "discovery") {
        packet_log::write(packet_log::Level::Info, "DISCOVERY_START", taskLogContext(task, task.connectionId));
    }
}

void CollectorPacketProcessor::ingressReceived(const IngressPacket& packet) const {
    if (!captureBytes()) {
        return;
    }
    const auto codes = deviceCodesForConnection(packet.connectionId);
    packet_log::write(packet_log::Level::Debug, "RX_BYTES", ingressLogContext(packet, codes), packet.payload);
}

void CollectorPacketProcessor::ingressDropped(const IngressPacket& packet) const {
    if (!packet_log::enabled(packet_log::Level::Error)) {
        return;
    }
    const auto codes = deviceCodesForConnection(packet.connectionId);
    packet_log::write(packet_log::Level::Error, "RX_DROPPED", ingressLogContext(packet, codes), packet.payload, "raw_ingress_backpressure");
}

void CollectorPacketProcessor::connectionOpened(const ProtocolConnectionInfo& info) const {
    packet_log::write(packet_log::Level::Info, "CONNECTED", connectionLogContext(info));
}

void CollectorPacketProcessor::connectionClosed(const ProtocolConnectionInfo& info, std::string_view reason) const {
    packet_log::write(packet_log::Level::Warn, "DISCONNECTED", connectionLogContext(info), {}, reason);
}

void CollectorPacketProcessor::staleConnection(const ProtocolConnectionInfo& info) const {
    packet_log::write(packet_log::Level::Warn, "RX_REJECTED", connectionLogContext(info), {}, "stale_session_epoch");
}

void CollectorPacketProcessor::ingressRejected(const IngressPacket& packet) const {
    if (!packet_log::enabled(packet_log::Level::Warn)) {
        return;
    }
    const auto codes = deviceCodesForConnection(packet.connectionId);
    packet_log::write(packet_log::Level::Warn, "RX_REJECTED", ingressLogContext(packet, codes), packet.payload, "stale_session_epoch");
}

void CollectorPacketProcessor::ingressFailed(const IngressPacket& packet, std::string_view failure) const {
    if (!packet_log::enabled(packet_log::Level::Error)) {
        return;
    }
    const auto codes = deviceCodesForConnection(packet.connectionId);
    packet_log::write(packet_log::Level::Error, "PARSE_ERROR", ingressLogContext(packet, codes), packet.payload, failure);
}

void CollectorPacketProcessor::sending(const EgressLogContext& egress) const {
    packet_log::write(packet_log::Level::Debug, "TX_BYTES", egressLogContext(egress), egress.debugPayload);
}

void CollectorPacketProcessor::sent(const EgressLogContext& egress, bool success) const {
    packet_log::write(success ? packet_log::Level::Debug : packet_log::Level::Error, success ? "TX_SUCCESS" : "TX_FAILED", egressLogContext(egress), {}, success ? std::string_view{} : std::string_view("socket_write_failed"));
}

void CollectorPacketProcessor::protocolClosed(const ProtocolAction& action) const {
    packet_log::write(packet_log::Level::Warn, hasMarker(action.reason, "timeout") ? "TIMEOUT" : "PROTOCOL_CLOSE", actionLogContext(action, "protocol"), {}, action.reason);
}

void CollectorPacketProcessor::deviceBound(const ProtocolAction& action) const {
    packet_log::write(packet_log::Level::Info, "DEVICE_BOUND", actionLogContext(action, "bind"));
}

void CollectorPacketProcessor::parsed(const message::ParsedDeviceMessage& parsed) const {
    if (captureBytes()) {
        packet_log::write(packet_log::Level::Debug, "PARSE_SUCCESS", parsedLogContext(parsed), {}, parsed.source);
    }
}

void CollectorPacketProcessor::commandCompleted(const ProtocolAction& action, const message::ProtocolTask* task, bool success) const {
    auto context = task ? taskLogContext(*task, action.connectionId) : actionLogContext(action, "command");
    context.causationId = action.commandId;
    const auto event = success
        ? (task && task->kind == "discovery" ? "DISCOVERY_COMPLETED" : "COMMAND_COMPLETED")
        : hasMarker(action.reason, "timeout") ? "TIMEOUT"
                                              : (task && task->kind == "discovery" ? "DISCOVERY_FAILED" : "COMMAND_FAILED");
    packet_log::write(success ? packet_log::Level::Info : packet_log::Level::Warn, event, context, {}, action.reason);
}

void CollectorPacketProcessor::deadlineFired(std::string_view connectionId, std::uint64_t token) const {
    ProtocolAction diagnostic;
    diagnostic.connectionId = connectionId;
    const auto reason = std::to_string(token);
    packet_log::write(packet_log::Level::Debug, "DEADLINE_FIRED", actionLogContext(diagnostic, "deadline"), {}, reason);
}

void CollectorPacketProcessor::deadlineUnresolved(std::string_view connectionId) const {
    ProtocolAction diagnostic;
    diagnostic.connectionId = connectionId;
    packet_log::write(packet_log::Level::Warn, "TIMEOUT", actionLogContext(diagnostic, "deadline"), {}, "deadline_expired_without_protocol_action");
}

ruvia::task<void> CollectorPacketProcessor::completeAcquisition(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, const ProtocolAction& action) {
    if (action.kind == ProtocolActionKind::FinishAcquisition) {
        co_await packet_log::DebugPacketProcessor::finishAcquisition(redis, scope, action.acquisitionId, action.reason);
    } else if (!action.commandId.empty()) {
        co_await packet_log::DebugPacketProcessor::finishAcquisition(redis, scope, action.commandId, action.kind == ProtocolActionKind::CompleteCommand ? "success" : "failed");
    }
}

ruvia::task<void> CollectorPacketProcessor::recordDebugPacket(const ruvia::redis_executor& redis, const message::RedisChannelScope& scope, service::common::UuidV7State& uuidState, const LinkDefinition& link, const DeviceDefinition* device, std::string_view direction, std::string_view address, std::span<const std::uint8_t> bytes, std::int64_t timestamp, bool deviceOnly, std::string_view eventId, std::string_view status, std::string_view reason, std::string_view parsedJson, std::string_view replyToPacketId, std::string_view acquisitionId) {
    if (!link.debugEnabled && !(device && device->debugEnabled)) {
        co_return;
    }
    try {
        co_await packet_log::DebugPacketProcessor::recordPacket(redis, scope, uuidState, link.id, device ? std::string_view(device->id) : std::string_view{}, direction, "collector", address, bytes, timestamp, link.debugEnabled && !deviceOnly, device && device->debugEnabled, eventId, status, reason, parsedJson, replyToPacketId, false, 0, acquisitionId);
    } catch (const std::exception& error) {
        LOG_WARN << "[Collector] debug_packet_failed: " << error.what();
    }
}

service::packet_log::Context CollectorPacketProcessor::ingressLogContext(const IngressPacket& packet, std::string_view deviceCodes) const noexcept {
    service::packet_log::Context context;
    context.workerIndex = workerIndex_;
    context.direction = "RX";
    context.operation = "transport";
    context.protocol = protocolForLink(packet.linkId);
    context.linkId = packet.linkId;
    context.deviceCode = deviceCodes;
    context.connectionId = packet.connectionId;
    context.remoteAddress = packet.remoteAddress;
    context.messageId = packet.messageId;
    context.sessionEpoch = packet.sessionEpoch;
    return context;
}

service::packet_log::Context CollectorPacketProcessor::connectionLogContext(const ProtocolConnectionInfo& info) const noexcept {
    service::packet_log::Context context;
    context.workerIndex = workerIndex_;
    context.operation = "connection";
    context.protocol = protocolForLink(info.linkId);
    context.linkId = info.linkId;
    context.connectionId = info.connectionId;
    context.remoteAddress = info.remoteAddress;
    context.sessionEpoch = info.sessionEpoch;
    return context;
}

service::packet_log::Context CollectorPacketProcessor::taskLogContext(const message::ProtocolTask& task, std::string_view connectionId) const noexcept {
    service::packet_log::Context context;
    context.workerIndex = workerIndex_;
    context.operation = task.kind;
    context.protocol = task.protocol;
    context.linkId = task.linkId;
    context.deviceId = task.deviceId;
    context.deviceCode = task.deviceCode;
    context.connectionId = connectionId.empty() ? task.connectionId : connectionId;
    context.messageId = task.messageId;
    context.causationId = task.causationId;
    context.sessionEpoch = task.sessionEpoch;
    const auto network = networkConnections_.find(context.connectionId);
    if (network != networkConnections_.end()) {
        context.remoteAddress = network->second.remoteAddress;
    }
    return context;
}

service::packet_log::Context CollectorPacketProcessor::actionLogContext(const ProtocolAction& action, std::string_view operation) const noexcept {
    service::packet_log::Context context;
    context.workerIndex = workerIndex_;
    context.operation = operation;
    context.deviceId = action.deviceId;
    context.deviceCode = action.deviceCode;
    context.connectionId = action.connectionId;
    context.causationId = action.commandId;
    const auto network = networkConnections_.find(action.connectionId);
    if (network != networkConnections_.end()) {
        context.linkId = network->second.linkId;
        context.remoteAddress = network->second.remoteAddress;
        context.sessionEpoch = network->second.sessionEpoch;
        context.protocol = protocolForLink(network->second.linkId);
    }
    return context;
}

service::packet_log::Context CollectorPacketProcessor::parsedLogContext(const message::ParsedDeviceMessage& parsed) const noexcept {
    service::packet_log::Context context;
    context.workerIndex = workerIndex_;
    context.direction = "RX";
    context.operation = "parse";
    context.protocol = parsed.protocol;
    context.linkId = parsed.linkId;
    context.deviceId = parsed.deviceId;
    context.deviceCode = parsed.deviceCode;
    context.connectionId = parsed.connectionId;
    context.messageId = parsed.messageId;
    context.causationId = parsed.causationId;
    const auto network = networkConnections_.find(parsed.connectionId);
    if (network != networkConnections_.end()) {
        context.remoteAddress = network->second.remoteAddress;
        context.sessionEpoch = network->second.sessionEpoch;
    }
    return context;
}

service::packet_log::Context CollectorPacketProcessor::egressLogContext(const EgressLogContext& egress) const noexcept {
    service::packet_log::Context context;
    context.workerIndex = workerIndex_;
    context.direction = "TX";
    context.operation = egress.operation;
    context.protocol = egress.protocol;
    context.linkId = egress.linkId;
    context.deviceId = egress.deviceId;
    context.deviceCode = egress.deviceCode;
    context.connectionId = egress.connectionId;
    context.remoteAddress = egress.remoteAddress;
    context.messageId = egress.messageId;
    context.causationId = egress.causationId;
    context.sessionEpoch = egress.sessionEpoch;
    return context;
}

bool CollectorPacketProcessor::hasMarker(std::string_view value, std::string_view marker) noexcept {
    return value.find(marker) != std::string_view::npos;
}

} // namespace service::collector
