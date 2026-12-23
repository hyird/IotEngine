#pragma once

#include <ruvia/model_json.h>

namespace service::edge {

RUVIA_MODEL(
    AcquisitionValues,
    RUVIA_OPTIONAL_FIELD(function_code, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(direction, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(values, ruvia::model_map<ruvia::json_value>)
);

} // namespace service::edge
