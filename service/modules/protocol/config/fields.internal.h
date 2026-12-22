#pragma once

#include <ruvia/model_json.h>

namespace service::protocol::internal {

// 与 jsonb 浅合并一致：同名字段以后者为准，保留未知字段、null 和原始数字精度。
void overlayConfig(ruvia::model_map<ruvia::json_value>& fields, const ruvia::json_value& config);

} // namespace service::protocol::internal
