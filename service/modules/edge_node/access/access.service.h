#pragma once

#include <string_view>

#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"

namespace service::edge_node {

class EdgeAccessService final {
  public:
    static ruvia::task<void> applyEdgeNodeScope(service::middleware::RequestContext& c, ruvia::db_query_builder<entities::EdgeNodeEntity>& builder);

    static ruvia::task<void> requireNodeAccess(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view requiredAction);

    static ruvia::task<void> requireNodeCapability(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view key, std::string_view feature);
};

} // namespace service::edge_node
