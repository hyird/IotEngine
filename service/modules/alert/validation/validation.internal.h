#pragma once

#include <string>
#include <vector>

#include <ruvia/model_containers.h>
#include <ruvia/model_scalars.h>

namespace service::alert {

std::vector<std::string> uniqueAlertIds(const ruvia::model_array<ruvia::model_string>& values);

} // namespace service::alert
