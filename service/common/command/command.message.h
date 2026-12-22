#pragma once

#include <cstddef>
#include <string_view>

#include <ruvia/model_json.h>

namespace service::message::command {

// command.submit: 设备写指令提交（管理接口经 RPC 调用）；elements 为 [要素 ID, 写入值] 对，回执为按序的命令 ID。
RUVIA_MODEL(SubmitRequest, RUVIA_REQUIRED_FIELD(actor, ruvia::model_string), RUVIA_REQUIRED_FIELD(idempotencyKey, ruvia::model_string), RUVIA_REQUIRED_FIELD(deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string), RUVIA_REQUIRED_FIELD(elements, ruvia::model_array<ruvia::model_array<ruvia::model_string>>));

RUVIA_MODEL(SubmitResult, RUVIA_REQUIRED_FIELD(commandIds, ruvia::model_array<ruvia::model_string>));

// command_operation 存储及事件沿用 elementId，管理 API 单独映射为 element_id。
RUVIA_MODEL(StoredCommandElement, RUVIA_REQUIRED_FIELD(elementId, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::model_string));
RUVIA_MODEL(StoredActualValue, RUVIA_REQUIRED_FIELD(elementId, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(kind, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::model_string), RUVIA_REQUIRED_FIELD(unit, ruvia::model_string));

inline constexpr std::size_t kMaxActualValues = 8;

inline bool terminalState(std::string_view state) {
    return state == "SUCCEEDED" || state == "REJECTED" || state == "UNKNOWN" || state == "READBACK_MISMATCH" ||
        state == "FAILED";
}

} // namespace service::message::command
