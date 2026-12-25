#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class EdgeGroupService final {
  public:
    static ruvia::task<ruvia::model_boxed_array<EdgeGroupDto>> groups(service::middleware::RequestContext& c);

    static ruvia::task<service::common::Result<void>> createGroup(service::middleware::RequestContext& c, const EdgeGroupBody& body);

    static ruvia::task<service::common::Result<void>> updateGroup(service::middleware::RequestContext& c, std::string_view id, const EdgeGroupBody& body);

    static ruvia::task<service::common::Result<void>> removeGroup(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<service::common::Result<void>> setNodeGroup(service::middleware::RequestContext& c, std::string_view id, const NodeGroupBody& body);
};

} // namespace service::edge_node
