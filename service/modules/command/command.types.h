#pragma once

#include <ruvia/model_schema.h>

#include "service/modules/device/device.types.h"

namespace service::command {

RUVIA_MODEL(SubmitCommandBody, RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string, RUVIA_UUID("控制消息 ID 必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("idempotency_key", idempotencyKey, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("deviceId", deviceId, ruvia::model_string), RUVIA_REQUIRED_FIELD(elements, ruvia::model_array<service::device::DeviceCommandElementBody>, RUVIA_MIN(1, "请至少选择一个下发要素"), RUVIA_MAX(256, "单次最多下发 256 个要素")));

RUVIA_MODEL(CommandStatusQuery, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("id 必须是 UUID")));

} // namespace service::command
