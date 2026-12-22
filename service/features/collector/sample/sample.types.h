#pragma once

#include <ruvia/model_json.h>

namespace service::collector {

RUVIA_MODEL(SamplePoint, RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(unit, ruvia::model_string));

RUVIA_MODEL(SampleValues, RUVIA_REQUIRED_FIELD_NAME("function_code", functionCode, ruvia::model_string), RUVIA_REQUIRED_FIELD(values, ruvia::model_map<SamplePoint>));

// 轮次合并保留原始点位对象，包括协议特有的字段和数值精度。
RUVIA_MODEL(AcquisitionSummary, RUVIA_OPTIONAL_FIELD_NAME("function_code", functionCode, ruvia::model_string), RUVIA_REQUIRED_FIELD(values, ruvia::model_map<ruvia::json_value>));

} // namespace service::collector
