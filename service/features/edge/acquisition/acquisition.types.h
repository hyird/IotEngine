#pragma once

#include <cstdint>

#include <ruvia/model_schema.h>

namespace service::edge {

RUVIA_MODEL(AcquisitionSampleDocument, RUVIA_REQUIRED_FIELD(linkId, ruvia::model_string), RUVIA_REQUIRED_FIELD(modelId, ruvia::model_string), RUVIA_REQUIRED_FIELD(protocol, ruvia::model_string), RUVIA_REQUIRED_FIELD(occurredAtMs, std::int64_t), RUVIA_REQUIRED_FIELD(valuesJson, ruvia::model_string), RUVIA_REQUIRED_FIELD(storagePolicy, ruvia::model_string));

} // namespace service::edge
