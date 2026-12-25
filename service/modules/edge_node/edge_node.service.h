#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class EdgeNodeService final {
  public:
    static ruvia::task<service::common::Result<void>> syncNode(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<service::common::Result<void>> reorderNodes(service::middleware::RequestContext& c, const ReorderNodesBody& body);

    static ruvia::task<service::common::Result<void>> setEnrollment(service::middleware::RequestContext& c, std::string_view id, const EnrollmentBody& body);

    static ruvia::task<service::common::Result<void>> removeEnrollment(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<service::common::Result<void>> renameNode(service::middleware::RequestContext& c, std::string_view id, const NodeNameBody& body);
};

} // namespace service::edge_node
