#pragma once

#include <cstdint>

#include <ruvia/model_containers.h>
#include <ruvia/model_schema.h>

namespace service::command {

RUVIA_MODEL(DeviceCommandOptionDto, RUVIA_OPTIONAL_FIELD(label, ruvia::model_string), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string));

RUVIA_MODEL(DeviceCommandOperationElementDto, RUVIA_OPTIONAL_FIELD(required, bool), RUVIA_OPTIONAL_FIELD_NAME("elementId", elementId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string), RUVIA_OPTIONAL_FIELD(options, ruvia::model_boxed_array<DeviceCommandOptionDto>), RUVIA_OPTIONAL_FIELD_NAME("registerType", registerType, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("dataType", dataType, ruvia::model_string), RUVIA_OPTIONAL_FIELD(size, std::int64_t), RUVIA_OPTIONAL_FIELD(encode, ruvia::model_string), RUVIA_OPTIONAL_FIELD(length, std::int64_t), RUVIA_OPTIONAL_FIELD(digits, std::int64_t));

RUVIA_MODEL(DeviceCommandOperationDto, RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(elements, ruvia::model_boxed_array<DeviceCommandOperationElementDto>));

} // namespace service::command
