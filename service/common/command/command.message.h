#pragma once

#include <string_view>

#include <ruvia/model_json.h>

namespace service::message::command {

// command.submit: 设备写指令提交（管理接口经 RPC 调用）；elements 为 [要素 ID, 写入值] 对，回执为按序的命令 ID。
RUVIA_MODEL(SubmitRequest, RUVIA_REQUIRED_FIELD(actor, ruvia::model_string), RUVIA_REQUIRED_FIELD(idempotencyKey, ruvia::model_string), RUVIA_REQUIRED_FIELD(deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string), RUVIA_REQUIRED_FIELD(elements, ruvia::model_array<ruvia::model_array<ruvia::model_string>>));

RUVIA_MODEL(SubmitResult, RUVIA_REQUIRED_FIELD(commandIds, ruvia::model_array<ruvia::model_string>));

inline bool terminalState(std::string_view state) {
    return state == "SUCCEEDED" || state == "REJECTED" || state == "UNKNOWN" || state == "READBACK_MISMATCH" ||
        state == "FAILED";
}

} // namespace service::message::command
