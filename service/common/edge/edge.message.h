#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/model_json.h>

#include "service/common/messaging/redis_scope.h"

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
inline constexpr std::string_view kIoTaskType = "io";

enum class NodeOperation : std::uint8_t {
    QueueNetwork,
    QueueIo,
    QueueFirmware,
    RequestLogs,
    ModbusGateway,
    SetLogLevel,
};

inline std::string ioStateKey(std::string_view nodeId) {
    return std::string(kIoStatePrefix) + std::string(nodeId);
}

RUVIA_MODEL(ExternalIoChannelCapability, RUVIA_REQUIRED_FIELD(channel, ruvia::model_string), RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_REQUIRED_FIELD(available, bool), RUVIA_REQUIRED_FIELD(controllable, bool));
RUVIA_MODEL(ExternalIoCapability, RUVIA_REQUIRED_FIELD(supported, bool), RUVIA_REQUIRED_FIELD(channels, ruvia::model_array<ExternalIoChannelCapability>));
RUVIA_MODEL(ExternalIoNodeCapability, RUVIA_REQUIRED_FIELD(externalIo, ExternalIoCapability), RUVIA_OPTIONAL_FIELD(protocols, ruvia::model_array<ruvia::model_string>));

RUVIA_MODEL(IoChannelState, RUVIA_REQUIRED_FIELD(channel, ruvia::model_string), RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_REQUIRED_FIELD(available, bool), RUVIA_REQUIRED_FIELD(controllable, bool), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string));
RUVIA_MODEL(IoSnapshot, RUVIA_REQUIRED_FIELD(channels, ruvia::model_array<IoChannelState>));
RUVIA_MODEL(IoTaskRequest, RUVIA_REQUIRED_FIELD(channel, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, bool), RUVIA_REQUIRED_FIELD(startBeforeMs, std::int64_t), RUVIA_REQUIRED_FIELD(session, ruvia::model_string));
inline constexpr std::uint32_t kProtocolVersion = 6;

inline constexpr std::string_view kDefaultPlatformId{
    "00000000-0000-7000-8000-000000000001"
};

inline constexpr std::size_t kMaxMessageSize{ 16U * 1024U };

// Node session lease written by the edge gateway and read by management modules.
inline std::string sessionKey(std::string_view nodeId) {
    return "iot:edge:session:" + std::string(nodeId);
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

inline std::string configDeliveryKey(std::string_view nodeId) {
    return "iot:edge:config-delivery:" + std::string(nodeId);
}

inline std::string configGenerationKey(std::string_view nodeId) {
    return "iot:edge:config-generation:" + std::string(nodeId);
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

inline std::string modbusGatewayResultKey(const RedisChannelScope& scope, std::string_view nodeId, std::string_view requestId) {
    return scope.name({ "edge:modbus-gateway:", nodeId, ":", requestId });
}

inline std::string logLevelResultKey(const RedisChannelScope& scope, std::string_view requestId) {
    return scope.name({ "edge:log-level:result:", requestId });
}
} // namespace edge

} // namespace service::message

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

namespace service::message::serial_debug {

// The same command is validated on the debug socket and relayed to the node processor.
RUVIA_MODEL(Command, RUVIA_REQUIRED_FIELD(action, ruvia::model_string, RUVIA_ONE_OF("串口操作无效", "manual", "monitor", "write", "keepalive")), RUVIA_REQUIRED_FIELD(requestId, std::int64_t, RUVIA_MIN(2, "指令序号无效"), RUVIA_MAX(9007199254740991LL, "指令序号无效")), RUVIA_OPTIONAL_FIELD(baudRate, std::int64_t), RUVIA_OPTIONAL_FIELD(dataBits, std::int64_t), RUVIA_OPTIONAL_FIELD(stopBits, std::int64_t), RUVIA_OPTIONAL_FIELD(parity, ruvia::model_string), RUVIA_OPTIONAL_FIELD(rs485, bool), RUVIA_OPTIONAL_FIELD(hex, ruvia::model_string, RUVIA_MAX_BYTES(2048, "每次最多发送 1024 字节")));

RUVIA_MODEL(Request, RUVIA_REQUIRED_FIELD(nodeId, ruvia::model_string), RUVIA_REQUIRED_FIELD(userId, ruvia::model_string), RUVIA_REQUIRED_FIELD(connectionId, ruvia::model_string), RUVIA_REQUIRED_FIELD(sessionId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(path, ruvia::model_string), RUVIA_OPTIONAL_FIELD(after, std::int64_t), RUVIA_OPTIONAL_FIELD(command, Command));

RUVIA_MODEL(OpenReply, RUVIA_REQUIRED_FIELD(id, ruvia::model_string));

RUVIA_MODEL(Settings, RUVIA_REQUIRED_FIELD(path, ruvia::model_string), RUVIA_REQUIRED_FIELD(baudRate, std::int64_t), RUVIA_REQUIRED_FIELD(dataBits, std::int64_t), RUVIA_REQUIRED_FIELD(stopBits, std::int64_t), RUVIA_REQUIRED_FIELD(parity, ruvia::model_string), RUVIA_REQUIRED_FIELD(rs485, bool));

// One event stored in outputKey() and returned to the browser.
RUVIA_MODEL(Event, RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_REQUIRED_FIELD(requestId, std::int64_t), RUVIA_REQUIRED_FIELD(manual, bool), RUVIA_REQUIRED_FIELD(direction, ruvia::model_string), RUVIA_REQUIRED_FIELD(hex, ruvia::model_string), RUVIA_REQUIRED_FIELD(timestamp, std::int64_t), RUVIA_REQUIRED_FIELD(sequence, std::int64_t), RUVIA_REQUIRED_FIELD(droppedBytes, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::model_string), RUVIA_REQUIRED_FIELD(settings, Settings));

RUVIA_MODEL(EventsReply, RUVIA_REQUIRED_FIELD(events, ruvia::model_boxed_array<Event>), RUVIA_REQUIRED_FIELD(cursor, std::int64_t));

} // namespace service::message::serial_debug

namespace service::message::terminal {

// edge-terminal: browser terminal operations relayed by the edge node module.
RUVIA_MODEL(Request, RUVIA_REQUIRED_FIELD(nodeId, ruvia::model_string), RUVIA_REQUIRED_FIELD(sessionId, ruvia::model_string), RUVIA_REQUIRED_FIELD(connectionId, ruvia::model_string), RUVIA_REQUIRED_FIELD(userId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(columns, std::int64_t), RUVIA_OPTIONAL_FIELD(rows, std::int64_t), RUVIA_OPTIONAL_FIELD(content, ruvia::model_string), RUVIA_OPTIONAL_FIELD(sequence, std::int64_t), RUVIA_OPTIONAL_FIELD(after, std::int64_t), RUVIA_OPTIONAL_FIELD(ready, bool), RUVIA_OPTIONAL_FIELD(closed, bool));

RUVIA_MODEL(OpenReply, RUVIA_REQUIRED_FIELD(id, ruvia::model_string));

RUVIA_MODEL(Event, RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string), RUVIA_OPTIONAL_FIELD(content, ruvia::model_string), RUVIA_OPTIONAL_FIELD(sequence, std::int64_t));

RUVIA_MODEL(EventsReply, RUVIA_REQUIRED_FIELD(events, ruvia::model_boxed_array<Event>), RUVIA_REQUIRED_FIELD(more, bool));

RUVIA_MODEL(InputStatusReply, RUVIA_REQUIRED_FIELD(acknowledged, bool));

} // namespace service::message::terminal

namespace service::message::edge {

enum class EdgeTaskStatus : std::uint8_t {
    Pending,
    Running,
    Accepted,
    Succeeded,
    Failed,
    Cancelled,
    Expired,
};

enum class EdgeTaskAction : std::uint8_t {
    Dispatch,
    Accept,
    Succeed,
    Fail,
    Cancel,
    Expire,
};

[[nodiscard]] constexpr std::string_view edgeTaskStatusText(EdgeTaskStatus status) noexcept {
    switch (status) {
        case EdgeTaskStatus::Pending:
            return "pending";
        case EdgeTaskStatus::Running:
            return "running";
        case EdgeTaskStatus::Accepted:
            return "accepted";
        case EdgeTaskStatus::Succeeded:
            return "succeeded";
        case EdgeTaskStatus::Failed:
            return "failed";
        case EdgeTaskStatus::Cancelled:
            return "cancelled";
        case EdgeTaskStatus::Expired:
            return "expired";
    }
    return "failed";
}

[[nodiscard]] constexpr std::optional<EdgeTaskStatus> parseEdgeTaskStatus(std::string_view text) noexcept {
    if (text == "pending") {
        return EdgeTaskStatus::Pending;
    }
    if (text == "running") {
        return EdgeTaskStatus::Running;
    }
    if (text == "accepted") {
        return EdgeTaskStatus::Accepted;
    }
    if (text == "succeeded") {
        return EdgeTaskStatus::Succeeded;
    }
    if (text == "failed") {
        return EdgeTaskStatus::Failed;
    }
    if (text == "cancelled") {
        return EdgeTaskStatus::Cancelled;
    }
    if (text == "expired") {
        return EdgeTaskStatus::Expired;
    }
    return std::nullopt;
}

// 显式纯领域 Edge 任务状态机：集中定义进行态与终态转换，禁止终态被重复覆写。
struct EdgeTaskStateMachine final {
    [[nodiscard]] static constexpr bool isTerminal(EdgeTaskStatus status) noexcept {
        return status == EdgeTaskStatus::Succeeded || status == EdgeTaskStatus::Failed ||
            status == EdgeTaskStatus::Cancelled || status == EdgeTaskStatus::Expired;
    }

    [[nodiscard]] static constexpr bool isActive(EdgeTaskStatus status) noexcept {
        return !isTerminal(status);
    }

    [[nodiscard]] static std::optional<EdgeTaskStatus> transition(EdgeTaskStatus current, EdgeTaskAction action) noexcept {
        if (isTerminal(current)) {
            return std::nullopt;
        }
        switch (action) {
            case EdgeTaskAction::Dispatch:
                return current == EdgeTaskStatus::Pending ? std::optional(EdgeTaskStatus::Running) : std::nullopt;
            case EdgeTaskAction::Accept:
                return (current == EdgeTaskStatus::Pending || current == EdgeTaskStatus::Running)
                    ? std::optional(EdgeTaskStatus::Accepted)
                    : std::nullopt;
            case EdgeTaskAction::Succeed:
                return EdgeTaskStatus::Succeeded;
            case EdgeTaskAction::Fail:
                return EdgeTaskStatus::Failed;
            case EdgeTaskAction::Cancel:
                return EdgeTaskStatus::Cancelled;
            case EdgeTaskAction::Expire:
                return EdgeTaskStatus::Expired;
        }
        return std::nullopt;
    }
};

} // namespace service::message::edge
