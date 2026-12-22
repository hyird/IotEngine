#pragma once

#include <cstdint>

#include <ruvia/model_containers.h>
#include <ruvia/model_schema.h>

#include "service/modules/command/operations.types.h"

namespace service::command {

RUVIA_MODEL(DeviceCommandElementBody, RUVIA_OPTIONAL_FIELD_NAME("elementId", elementId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string));

RUVIA_MODEL(DeviceCommandBody, RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string, RUVIA_UUID("控制消息 ID 必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("idempotency_key", idempotencyKey, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("deviceId", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(elements, ruvia::model_array<DeviceCommandElementBody>, RUVIA_MIN(1, "请至少选择一个下发要素"), RUVIA_MAX(256, "单次最多下发 256 个要素")));

RUVIA_MODEL(SubmitCommandBody, RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string, RUVIA_UUID("控制消息 ID 必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("idempotency_key", idempotencyKey, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("deviceId", deviceId, ruvia::model_string), RUVIA_REQUIRED_FIELD(elements, ruvia::model_array<DeviceCommandElementBody>, RUVIA_MIN(1, "请至少选择一个下发要素"), RUVIA_MAX(256, "单次最多下发 256 个要素")));

RUVIA_MODEL(CommandDeviceParams, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("id 必须是 UUID")));

RUVIA_MODEL(ModbusCommandEventsQuery, RUVIA_REQUIRED_FIELD(commandIds, ruvia::model_string, RUVIA_MIN_BYTES(36, "至少指定一个命令 ID"), RUVIA_MAX_BYTES(9471, "最多订阅 256 条命令")));

RUVIA_MODEL(DeviceCommandCreateDto, RUVIA_OPTIONAL_FIELD_NAME("command_ids", commandIds, ruvia::model_boxed_array<ruvia::model_string>), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string));

RUVIA_MODEL(DeviceCommandActualValueDto, RUVIA_OPTIONAL_FIELD_NAME("element_id", elementId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(kind, ruvia::model_string), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string));

RUVIA_MODEL(DeviceCommandStatusDto, RUVIA_OPTIONAL_FIELD_NAME("command_id", commandId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_code", deviceCode, ruvia::model_string), RUVIA_OPTIONAL_FIELD(protocol, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("created_at_ms", createdAtMs, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("completed_at_ms", completedAtMs, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("actual_values", actualValues, ruvia::model_boxed_array<DeviceCommandActualValueDto>));

RUVIA_MODEL(DeviceCommandStatusesDto, RUVIA_OPTIONAL_FIELD(complete, bool), RUVIA_OPTIONAL_FIELD(statuses, ruvia::model_boxed_array<DeviceCommandStatusDto>));

RUVIA_MODEL(DeviceCommandCreateResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, DeviceCommandCreateDto));

RUVIA_MODEL(DeviceCommandStatusesResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, DeviceCommandStatusesDto));
} // namespace service::command
