#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_json.h>

#include "service/common/redis_scope.h"

namespace service::message::configuration {

inline std::string startupProjectionKey(std::string_view instance) {
    return "iot:v3:startup:configuration:" + std::string(instance);
}

inline std::string runtimeChangesStream() {
    return "iot:channel:runtime:config-work";
}

} // namespace service::message::configuration

namespace service::message::sync {

inline std::string startupKey(std::string_view instance) {
    return "iot:v3:startup:sync:" + std::string(instance);
}

} // namespace service::message::sync

namespace service::message::alert {

inline std::string startupKey(std::string_view instance) {
    return "iot:v3:startup:alert:" + std::string(instance);
}

} // namespace service::message::alert

namespace service::message::packet_log {

// Bounded debug packet indexes written by the packet log feature and read by modules.
inline std::string linkIndexKey(std::string_view linkId) {
    return "iot:debug:v4:link:" + std::string(linkId);
}

inline std::string deviceIndexKey(std::string_view deviceId) {
    return "iot:debug:v4:device:" + std::string(deviceId);
}

} // namespace service::message::packet_log

namespace service::message::collector {

inline constexpr std::int64_t kConnectionTtlMilliseconds = 15000;
inline constexpr std::string_view kConnectionPrefix{ "iot:v3:device:connection:" };
inline constexpr std::string_view kConnectionDeadlinesKey{ "iot:v3:device:connection:deadlines" };
inline constexpr std::string_view kLinkOwnerPrefix{ "iot:v2:owner:link:" };

// 进程退出后 Redis 会移除订阅，而连接和链路租约可能仍在有效期内。
inline std::string presenceChannel(const RedisChannelScope& scope, std::string_view instance) {
    return scope.name({ "collector:online:", instance });
}

inline std::string connectionKey(std::string_view deviceId) {
    return std::string(kConnectionPrefix) + std::string(deviceId);
}

inline std::string linkOwnerKey(std::string_view linkId) {
    return std::string(kLinkOwnerPrefix) + std::string(linkId);
}

// Per-Worker link runtime snapshots: <prefix><instance>:<worker index>.
inline std::string linkRuntimePrefix(std::string_view linkId) {
    return "iot:runtime:link:" + std::string(linkId) + ":worker:";
}

inline constexpr std::string_view kTargetOwnerPrefix{ "iot:v2:owner:target:" };
inline constexpr std::string_view kCommandSentPrefix{ "iot:v2:command:sent:" };
inline constexpr std::string_view kDebugAcquisitionPrefix{ "iot:debug:v4:acquisition:" };
inline constexpr std::string_view kDebugPacketPrefix{ "iot:debug:v4:packet:" };

inline std::string targetOwnerKey(std::string_view linkId, std::string_view targetId) {
    return std::string(kTargetOwnerPrefix) + std::string(linkId) + ":" + std::string(targetId);
}

inline std::string commandSentKey(std::string_view messageId) {
    return std::string(kCommandSentPrefix) + std::string(messageId);
}

} // namespace service::message::collector

namespace service::message::telemetry {

inline std::string startupHydrationKey(std::string_view instance) {
    return "iot:v3:startup:latest:" + std::string(instance);
}

inline std::string latestKey(std::string_view deviceId) {
    return "iot:v2:device:" + std::string(deviceId) + ":latest";
}

inline std::string runtimeKey(std::string_view deviceId) {
    return "iot:v2:runtime:device:" + std::string(deviceId);
}

inline std::string canonicalPointText(std::string_view value, std::string_view dataType) {
    if (dataType != "BOOL") {
        return std::string(value);
    }
    if (value == "true" || value == "1") {
        return "1";
    }
    if (value == "false" || value == "0") {
        return "0";
    }
    return std::string(value);
}

inline std::string canonicalPointJson(std::string_view value, std::string_view dataType) {
    if (dataType != "BOOL") {
        return std::string(value);
    }
    if (value == "true" || value == "1") {
        return "1";
    }
    if (value == "false" || value == "0") {
        return "0";
    }
    if (value == "\"true\"" || value == "\"1\"") {
        return "\"1\"";
    }
    if (value == "\"false\"" || value == "\"0\"") {
        return "\"0\"";
    }
    return std::string(value);
}

// Dispatch 把 parsedStream() 的每条规范化遥测复制到五个消费者流；各消费者独立 XACK+XDEL。
inline constexpr std::string_view kHistoryStream{ "iot:v3:telemetry:history" };
inline constexpr std::string_view kLatestStream{ "iot:v3:telemetry:latest" };
inline constexpr std::string_view kAlertsStream{ "iot:v3:telemetry:alerts" };
inline constexpr std::string_view kDeliveryStream{ "iot:v3:telemetry:delivery" };
inline constexpr std::string_view kSyncStream{ "iot:v3:telemetry:sync" };
// 每条遥测 messageId 的复制回执：<prefix><messageId>，7 天过期。
inline constexpr std::string_view kFanoutReceiptPrefix{ "iot:telemetry:fanout:" };

inline constexpr std::string_view kOnlineDeadlinesBase{ "iot:v2:schedule:device:online-deadlines" };
inline constexpr std::string_view kDerivedReceiptPrefix{ "iot:derived:receipt:" };

inline std::string derivedReceiptKey(std::string_view messageId) {
    return std::string(kDerivedReceiptPrefix) + std::string(messageId);
}

inline constexpr std::string_view kRpcComponent{ "telemetry" };
inline constexpr std::string_view kInitializeOperation{ "initialize" };
inline constexpr std::string_view kProjectDeviceOperation{ "project-device" };
inline constexpr std::string_view kEraseDeviceOperation{ "erase-device" };
inline constexpr std::string_view kProjectProtocolOperation{ "project-protocol" };

} // namespace service::message::telemetry

namespace service::message::alert {

inline constexpr std::string_view kRpcComponent{ "alert" };
inline constexpr std::string_view kRefreshOperation{ "refresh" };

// 设备配置变更通知：configuration 消费运行配置变更后发布，alert 消费后刷新告警元数据。
inline constexpr std::string_view kMetadataChangesStream{ "iot:alert:metadata-changes" };

inline constexpr std::string_view kRuleDevicesKey{ "iot:alert:rule-devices" };
inline constexpr std::string_view kOfflineRulesKey{ "iot:alert:offline-rules" };
inline constexpr std::string_view kReadyKey{ "iot:alert:metadata-ready" };
inline constexpr std::string_view kOfflineDurationKeys{ "iot:alert:offline-duration-keys" };
inline constexpr std::string_view kOfflineDurationPrefix{ "iot:alert:offline-duration:" };
inline constexpr std::string_view kOfflineDeadlinesBase{ "iot:schedule:alert:offline-deadlines" };

inline std::string offlineDurationKey(std::string_view deviceId) {
    return std::string(kOfflineDurationPrefix) + std::string(deviceId);
}

} // namespace service::message::alert

namespace service::message::sync {

// 数据同步规则保存/删除后由管理接口请求刷新规则源设备投影（无负载）。
inline constexpr std::string_view kRpcComponent{ "sync" };
inline constexpr std::string_view kRefreshOperation{ "refresh" };

} // namespace service::message::sync

namespace service::message::realtime {

struct Point final {
    std::string id;
    std::string name;
    std::string unit;
    bool operator==(const Point&) const = default;
};

struct Device final {
    std::string id;
    std::string code;
    std::string name;
    std::vector<Point> points;
    bool operator==(const Device&) const = default;
};

inline std::string encodePoint(const Point& point) {
    std::string value;
    value.reserve(point.id.size() + point.name.size() + point.unit.size() + 2);
    value.append(point.id);
    value.push_back('\0');
    value.append(point.name);
    value.push_back('\0');
    value.append(point.unit);
    return value;
}

inline std::optional<Point> decodePoint(std::string_view value) {
    const auto first = value.find('\0');
    if (first == std::string_view::npos) {
        return std::nullopt;
    }
    const auto second = value.find('\0', first + 1);
    if (second == std::string_view::npos) {
        return std::nullopt;
    }
    return Point{ std::string(value.substr(0, first)),
                  std::string(value.substr(first + 1, second - first - 1)),
                  std::string(value.substr(second + 1)) };
}

} // namespace service::message::realtime

namespace service::message::projection {
inline constexpr std::string_view kRuntimeActiveVersionKey = "iot:config:runtime:active-version";
inline constexpr std::string_view kRuntimeVersionsKey = "iot:config:runtime:versions";
inline constexpr std::string_view kRuntimeVersionPrefix = "iot:config:runtime:";

inline std::string realtimeDeviceKey(std::string_view version, std::string_view deviceId) {
    return std::string(kRuntimeVersionPrefix) + std::string(version) + ":realtime-device:" + std::string(deviceId);
}

inline std::string realtimeDevicePointsKey(std::string_view version, std::string_view deviceId) {
    return realtimeDeviceKey(version, deviceId) + ":points";
}

} // namespace service::message::projection

namespace service::message::worker_metrics {

// One atomic, expiring entity per Worker; readers use the same wire columns.
inline constexpr char kSnapshotTable[] = "iot_worker_snapshot";
inline constexpr std::chrono::milliseconds kSnapshotTtl{ 15000 };

inline std::string snapshotId(std::size_t workerIndex, std::string_view instance) {
    return std::string(instance) + ":worker:" + std::to_string(workerIndex);
}

} // namespace service::message::worker_metrics

namespace service::message::command {

// command.submit: 设备写指令提交（管理接口经 RPC 调用）；elements 为 [要素 ID, 写入值] 对，回执为按序的命令 ID。
RUVIA_MODEL(SubmitRequest, RUVIA_REQUIRED_FIELD(actor, ruvia::model_string), RUVIA_REQUIRED_FIELD(idempotencyKey, ruvia::model_string), RUVIA_REQUIRED_FIELD(deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string), RUVIA_REQUIRED_FIELD(elements, ruvia::model_array<ruvia::model_array<ruvia::model_string>>));

RUVIA_MODEL(SubmitResult, RUVIA_REQUIRED_FIELD(commandIds, ruvia::model_array<ruvia::model_string>));

inline constexpr std::string_view kRpcComponent{ "command" };
inline constexpr std::string_view kSubmitOperation{ "submit" };

// Collector 命令结果与 Service 命令投影共享的状态语义。
inline constexpr std::array<std::string_view, 2> kResultAcceptingStatuses{ "DISPATCHING", "AWAITING_RESULT" };

inline std::string_view expiredDispatchState(bool claimPersisted) {
    return claimPersisted ? "UNKNOWN" : "REJECTED";
}

inline bool terminalState(std::string_view state) {
    return state == "SUCCEEDED" || state == "REJECTED" || state == "UNKNOWN" || state == "READBACK_MISMATCH" ||
        state == "FAILED";
}

inline bool retryableFailure(std::string_view reason) {
    static constexpr std::array<std::string_view, 12> permanentMarkers{
        "invalid",
        "required",
        "not_supported",
        "mismatch",
        "conflict",
        "queue_full",
        "busy",
        "negative_ack",
        "protocol_route_mismatch",
        "stale_session_epoch",
        "readback",
        "write_ack_missing"
    };
    const auto contains = [reason](std::string_view marker) {
        return reason.find(marker) != std::string_view::npos;
    };
    if (std::any_of(permanentMarkers.begin(), permanentMarkers.end(), contains)) {
        return false;
    }
    return contains("timeout") || contains("temporarily_unavailable") || contains("redis");
}

// 超时或回读失败不能证明物理写入没有发生。
inline std::string_view collectorResultState(bool success, std::string_view reason) {
    if (!success && reason.starts_with("device_negative_ack:")) {
        return "FAILED";
    }
    if (reason.find("write_ack_missing") != std::string_view::npos) {
        return "UNKNOWN";
    }
    if (reason.find("readback_mismatch") != std::string_view::npos) {
        return "READBACK_MISMATCH";
    }
    if (reason.find("readback") != std::string_view::npos) {
        return "UNKNOWN";
    }
    if (success) {
        return "SUCCEEDED";
    }
    if (reason == "command_invalid" || reason.starts_with("command_invalid:") || reason == "stale_session_epoch" ||
        reason == "dispatch_deadline_expired" || reason == "connection_route_missing" || reason.ends_with("_device_offline")) {
        return "REJECTED";
    }
    return "UNKNOWN";
}

} // namespace service::message::command
