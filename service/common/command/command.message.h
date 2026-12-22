#pragma once

#include <algorithm>
#include <array>
#include <string_view>

#include <ruvia/model_json.h>

namespace service::message::command {

// command.submit: 设备写指令提交（管理接口经 RPC 调用）；elements 为 [要素 ID, 写入值] 对，回执为按序的命令 ID。
RUVIA_MODEL(SubmitRequest, RUVIA_REQUIRED_FIELD(actor, ruvia::model_string), RUVIA_REQUIRED_FIELD(idempotencyKey, ruvia::model_string), RUVIA_REQUIRED_FIELD(deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string), RUVIA_REQUIRED_FIELD(elements, ruvia::model_array<ruvia::model_array<ruvia::model_string>>));

RUVIA_MODEL(SubmitResult, RUVIA_REQUIRED_FIELD(commandIds, ruvia::model_array<ruvia::model_string>));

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
