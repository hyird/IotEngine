#pragma once

#include <ruvia/model_json.h>

namespace service::protocol::internal {

void validateCommonFields(const ruvia::json_value& config, bool complete);

void validateSl651(const ruvia::json_value& config, bool complete);
void validateMc(const ruvia::json_value& config);
void validateFins(const ruvia::json_value& config);
void validateDlt645(const ruvia::json_value& config);
void validateS7(const ruvia::json_value& config, bool complete);
void validateModbus(const ruvia::json_value& config, bool complete);

} // namespace service::protocol::internal
