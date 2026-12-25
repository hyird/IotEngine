#pragma once

#include <ruvia/model_json.h>

#include "service/common/http/http.h"

namespace service::protocol::internal {

service::common::Result<void> validateCommonFields(const ruvia::json_value& config, bool complete);

service::common::Result<void> validateSl651(const ruvia::json_value& config, bool complete);
service::common::Result<void> validateMc(const ruvia::json_value& config);
service::common::Result<void> validateFins(const ruvia::json_value& config);
service::common::Result<void> validateDlt645(const ruvia::json_value& config);
service::common::Result<void> validateS7(const ruvia::json_value& config, bool complete);
service::common::Result<void> validateModbus(const ruvia::json_value& config, bool complete);

} // namespace service::protocol::internal
