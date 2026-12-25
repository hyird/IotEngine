#pragma once

#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_query.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::vpn {

ruvia::db_expr jsonKey(std::string_view key);
ruvia::model_array<ruvia::json_value> jsonObjectList(std::vector<std::string> objects);

ruvia::db_predicate vpnReadScope(const service::auth::AclActor& actor, const ruvia::db_expr& networkIdExpr, const ruvia::db_expr& edgeNodeIdExpr);
ruvia::task<service::common::Result<void>> requireNetworkAccess(service::middleware::RequestContext& c, std::string_view networkId, std::string_view requiredAction);
ruvia::task<service::common::Result<void>> requireDesktopSelectionAccess(service::middleware::RequestContext& c, std::string_view networkId, const std::vector<std::string>& edgeNodeIds);

} // namespace service::vpn
