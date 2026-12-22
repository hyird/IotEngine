#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class EdgeNodeService final {
  public:
    static ruvia::task<void> syncNode(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<void> reorderNodes(service::middleware::RequestContext& c, const ReorderNodesBody& body);

    static ruvia::task<void> setEnrollment(service::middleware::RequestContext& c, std::string_view id, const EnrollmentBody& body);

    static ruvia::task<void> removeEnrollment(service::middleware::RequestContext& c, std::string_view id);

    static ruvia::task<void> renameNode(service::middleware::RequestContext& c, std::string_view id, const NodeNameBody& body);
};

} // namespace service::edge_node
