#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/model_json.h>

#include "service/common/advisory_lock.h"
#include "service/common/message_envelope.h"
#include "service/common/redis_scope.h"

namespace service::message::serial_debug {
inline std::string inputKey(std::string_view nodeId) {
    return "iot:edge:serial:input:" + std::string(nodeId);
}

inline std::string outputKey(std::string_view nodeId, std::string_view sessionId) {
    return "iot:edge:serial:output:" + std::string(nodeId) + ":" + std::string(sessionId);
}

inline std::string eventTopic(const RedisChannelScope& scope, std::string_view nodeId, std::string_view sessionId) {
    return scope.name({ "edge-serial:", nodeId, ":", sessionId });
}
} // namespace service::message::serial_debug

namespace service::message {

namespace edge {
inline constexpr char kIoStatePrefix[] = "iot:edge:io:";
inline constexpr std::string_view kQueueIoOperation = "queue-io";
inline constexpr std::string_view kIoTaskType = "io";

inline std::string ioStateKey(std::string_view nodeId) {
    return std::string(kIoStatePrefix) + std::string(nodeId);
}

RUVIA_MODEL(IoChannelState, RUVIA_REQUIRED_FIELD(channel, ruvia::model_string), RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_REQUIRED_FIELD(available, bool), RUVIA_REQUIRED_FIELD(controllable, bool), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string));
RUVIA_MODEL(IoSnapshot, RUVIA_REQUIRED_FIELD(channels, ruvia::model_array<IoChannelState>));
RUVIA_MODEL(IoTaskRequest, RUVIA_REQUIRED_FIELD(channel, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, bool), RUVIA_REQUIRED_FIELD(startBeforeMs, std::int64_t), RUVIA_REQUIRED_FIELD(session, ruvia::model_string));
inline constexpr std::uint32_t kProtocolVersion = 6;

inline constexpr std::string_view kDefaultPlatformId{
    "00000000-0000-7000-8000-000000000001"
};

inline constexpr std::size_t kMaxMessageSize{ 16U * 1024U };

inline std::string authKey(std::string_view imei) {
    return "iot:edge:auth:" + std::string(imei);
}

// Node session lease written by the edge gateway and read by management modules.
inline std::string sessionKey(std::string_view nodeId) {
    return "iot:edge:session:" + std::string(nodeId);
}

inline std::string metadataKey(std::string_view nodeId) {
    return "iot:edge:metadata:" + std::string(nodeId);
}

inline std::string egressKey(std::string_view nodeId) {
    return "iot:edge:egress:" + std::string(nodeId);
}

inline std::string vpnQueueKey(std::string_view nodeId) {
    return "iot:edge:vpn:" + std::string(nodeId);
}

inline std::string configKey(std::string_view nodeId) {
    return "iot:edge:config:" + std::string(nodeId);
}

inline std::string configRevisionKey(std::string_view nodeId) {
    return "iot:edge:config-revision:" + std::string(nodeId);
}

inline std::string commandQueueKey(std::string_view nodeId) {
    return "iot:v2:edge:commands:" + std::string(nodeId);
}

inline std::string deviceStatusKey(std::string_view nodeId, std::string_view deviceId) {
    return "iot:runtime:edge:" + std::string(nodeId) + ":device:" + std::string(deviceId);
}

inline std::string logResultKey(const RedisChannelScope& scope, std::string_view requestId) {
    return scope.name({ "edge:log:result:", requestId });
}

inline std::string logSnapshotKey(std::string_view nodeId) {
    return "iot:edge:logs:snapshot:" + std::string(nodeId);
}

inline constexpr std::string_view kModbusGatewayOperation{ "modbus-gateway" };

inline std::string modbusGatewayResultKey(const RedisChannelScope& scope, std::string_view nodeId, std::string_view requestId) {
    return scope.name({ "edge:modbus-gateway:", nodeId, ":", requestId });
}

inline std::string logLevelResultKey(const RedisChannelScope& scope, std::string_view requestId) {
    return scope.name({ "edge:log-level:result:", requestId });
}
} // namespace edge

} // namespace service::message

namespace service::message::edge::dispatch {

inline constexpr std::string_view kGroup{ "iot-engine:edge-dispatch" };
inline constexpr std::string_view kNodeKind{ "node" };

inline std::string stream(std::size_t workerIndex, std::string_view instance) {
    return "iot:v2:edge:dispatch:" + std::string(instance) + ":" + std::to_string(workerIndex);
}

struct Event final {
    std::string kind;
    std::string nodeId;
};

inline Event eventFrom(const service::message::StreamMessage& message) {
    return {
        .kind = std::string(message.get("kind")),
        .nodeId = std::string(message.get("node_id")),
    };
}

} // namespace service::message::edge::dispatch

namespace service::message::terminal {

inline std::string terminalEventTopic(const RedisChannelScope& scope, std::string_view nodeId, std::string_view terminalId) {
    return scope.name({ "edge-terminal:", nodeId, ":", terminalId });
}

inline std::string terminalAckTopic(const RedisChannelScope& scope, std::string_view nodeId, std::string_view terminalId) {
    return terminalEventTopic(scope, nodeId, terminalId) + ":input-ack";
}

inline std::string terminalInputKey(std::string_view nodeId) {
    return "iot:edge:terminal:in:" + std::string(nodeId);
}

inline std::string terminalOutputKey(std::string_view nodeId, std::string_view terminalId) {
    return "iot:edge:terminal:out:" + std::string(nodeId) + ":" +
        std::string(terminalId);
}
} // namespace service::message::terminal

namespace service::message::edge::managed_network {

inline constexpr std::int64_t kConfigVersion = 5;
inline constexpr std::string_view k4gFirst = "4g_first";
inline constexpr std::string_view kWiredFirst = "wired_first";

RUVIA_MODEL(Capability, RUVIA_OPTIONAL_FIELD(uplinkPreference, ruvia::model_string), RUVIA_REQUIRED_FIELD(switchPorts, ruvia::model_array<ruvia::model_string>), RUVIA_REQUIRED_FIELD(switchModeActive, bool));

} // namespace service::message::edge::managed_network

namespace service::message::edge::projector_stream {

inline constexpr std::string_view kIngressKind{ "ingress" };
inline constexpr std::string_view kMetadataKind{ "metadata" };
inline constexpr std::string_view kStreamPrefix{ "iot:v3:edge:projector:" };
inline constexpr std::string_view kLeasePrefix{ "iot:v3:edge:projector:lease:" };
inline constexpr std::string_view kStreamRegistry{ "iot:v3:edge:projector:streams" };
inline constexpr std::string_view kRecoveryDeadlines{ "iot:v3:edge:projector:deadlines" };
inline constexpr std::int64_t kStartupLock = service::message::lock::kEdgeProjectorStartup;

inline std::string startupKey(std::string_view instance) {
    return "iot:v3:edge:projector:startup:" + std::string(instance);
}

inline std::string stream(std::size_t workerIndex, std::string_view instance) {
    return std::string(kStreamPrefix) + std::string(instance) + ":" + std::to_string(workerIndex);
}

inline std::string leaseKey(std::size_t workerIndex, std::string_view instance) {
    return std::string(kLeasePrefix) + std::string(instance) + ":" +
        std::to_string(workerIndex);
}

inline std::string ownerToken(std::size_t workerIndex, std::string_view instance) {
    return std::string(instance) + ":" + std::to_string(workerIndex);
}

} // namespace service::message::edge::projector_stream

namespace service::message::edge::firmware {

// Firmware storage cleanup is scheduled per Service Worker from its earliest
// deadline (edge_firmware/edge_task plus its own firmware directory). This RPC
// asks the receiving Worker to recompute that deadline after a change that can
// make it earlier. It is appended to the caller's own Worker request stream
// (service::message::rpc::Contract::requests), the payload is empty and the
// reply body is empty.
inline constexpr std::string_view kRpcComponent{ "edge-firmware" };
// Senders: modules/edge_node after a firmware upload or EdgeNode deletion
// finishes (service::utils::callRpc). The Edge projector runs on the same Worker as
// the driver and wakes it in memory (gateway::FirmwareCleanupSignal) instead.
inline constexpr std::string_view kScheduleCleanupOperation{ "schedule-cleanup" };

} // namespace service::message::edge::firmware

namespace service::message::edge {

inline constexpr std::string_view kRpcComponent{ "edge" };
inline constexpr std::string_view kQueueSnapshotOperation{ "queue-snapshot" };

} // namespace service::message::edge

namespace service::message::serial_debug {

inline constexpr std::string_view kRpcComponent{ "edge-serial" };

// edge-serial: browser serial debug operations relayed by the edge node module.
RUVIA_MODEL(Request, RUVIA_REQUIRED_FIELD(nodeId, ruvia::model_string), RUVIA_REQUIRED_FIELD(userId, ruvia::model_string), RUVIA_REQUIRED_FIELD(connectionId, ruvia::model_string), RUVIA_REQUIRED_FIELD(sessionId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(path, ruvia::model_string), RUVIA_OPTIONAL_FIELD(after, std::int64_t), RUVIA_OPTIONAL_FIELD(command, ruvia::json_value));

// The browser command carried in Request.command.
RUVIA_MODEL(Command, RUVIA_OPTIONAL_FIELD(action, ruvia::model_string), RUVIA_OPTIONAL_FIELD(requestId, std::int64_t), RUVIA_OPTIONAL_FIELD(baudRate, std::int64_t), RUVIA_OPTIONAL_FIELD(dataBits, std::int64_t), RUVIA_OPTIONAL_FIELD(stopBits, std::int64_t), RUVIA_OPTIONAL_FIELD(parity, ruvia::model_string), RUVIA_OPTIONAL_FIELD(rs485, bool), RUVIA_OPTIONAL_FIELD(hex, ruvia::model_string));

RUVIA_MODEL(OpenReply, RUVIA_REQUIRED_FIELD(id, ruvia::model_string));

RUVIA_MODEL(Settings, RUVIA_REQUIRED_FIELD(path, ruvia::model_string), RUVIA_REQUIRED_FIELD(baudRate, std::int64_t), RUVIA_REQUIRED_FIELD(dataBits, std::int64_t), RUVIA_REQUIRED_FIELD(stopBits, std::int64_t), RUVIA_REQUIRED_FIELD(parity, ruvia::model_string), RUVIA_REQUIRED_FIELD(rs485, bool));

// One event stored in outputKey() and returned to the browser.
RUVIA_MODEL(Event, RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_REQUIRED_FIELD(requestId, std::int64_t), RUVIA_REQUIRED_FIELD(manual, bool), RUVIA_REQUIRED_FIELD(direction, ruvia::model_string), RUVIA_REQUIRED_FIELD(hex, ruvia::model_string), RUVIA_REQUIRED_FIELD(timestamp, std::int64_t), RUVIA_REQUIRED_FIELD(sequence, std::int64_t), RUVIA_REQUIRED_FIELD(droppedBytes, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::model_string), RUVIA_REQUIRED_FIELD(settings, Settings));

RUVIA_MODEL(EventsReply, RUVIA_REQUIRED_FIELD(events, ruvia::model_boxed_array<Event>), RUVIA_REQUIRED_FIELD(cursor, std::int64_t));

} // namespace service::message::serial_debug

namespace service::message::terminal {

inline constexpr std::string_view kRpcComponent{ "edge-terminal" };

// edge-terminal: browser terminal operations relayed by the edge node module.
RUVIA_MODEL(Request, RUVIA_REQUIRED_FIELD(nodeId, ruvia::model_string), RUVIA_REQUIRED_FIELD(sessionId, ruvia::model_string), RUVIA_REQUIRED_FIELD(connectionId, ruvia::model_string), RUVIA_REQUIRED_FIELD(userId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(columns, std::int64_t), RUVIA_OPTIONAL_FIELD(rows, std::int64_t), RUVIA_OPTIONAL_FIELD(content, ruvia::model_string), RUVIA_OPTIONAL_FIELD(sequence, std::int64_t), RUVIA_OPTIONAL_FIELD(after, std::int64_t), RUVIA_OPTIONAL_FIELD(ready, bool), RUVIA_OPTIONAL_FIELD(closed, bool));

RUVIA_MODEL(OpenReply, RUVIA_REQUIRED_FIELD(id, ruvia::model_string));

RUVIA_MODEL(Event, RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string), RUVIA_OPTIONAL_FIELD(content, ruvia::model_string), RUVIA_OPTIONAL_FIELD(sequence, std::int64_t));

RUVIA_MODEL(EventsReply, RUVIA_REQUIRED_FIELD(events, ruvia::model_boxed_array<Event>), RUVIA_REQUIRED_FIELD(more, bool));

RUVIA_MODEL(InputStatusReply, RUVIA_REQUIRED_FIELD(acknowledged, bool));

} // namespace service::message::terminal
