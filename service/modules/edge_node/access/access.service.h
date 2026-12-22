#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.entity.h"

namespace service::edge_node {

ruvia::db_expr textDefault(const ruvia::db_expr& value, std::string_view fallback = {});

ruvia::db_expr booleanText(const ruvia::db_expr& value);

ruvia::db_expr safeBigInt(const ruvia::db_expr& value, std::int64_t fallback);

ruvia::task<void> applyEdgeNodeScope(service::middleware::RequestContext& c, ruvia::db_query_builder<entities::EdgeNodeEntity>& builder);

ruvia::task<void> requireNodeAccess(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view requiredAction);

ruvia::task<void> requireNodeCapability(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view key, std::string_view feature);

} // namespace service::edge_node
