#pragma once

#include <string_view>

#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/entities/edge_node.entity.h"
#include "service/middleware/request_context.h"

namespace service::edge_node {

class EdgeAccessService final {
  public:
    static ruvia::task<service::common::Result<void>> applyEdgeNodeScope(service::middleware::RequestContext& c, ruvia::db_query_builder<service::entities::EdgeNodeEntity>& builder);

    static ruvia::task<service::common::Result<void>> requireNodeAccess(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view requiredAction);

    static ruvia::task<service::common::Result<void>> requireNodeCapability(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view key, std::string_view feature);
};

} // namespace service::edge_node
