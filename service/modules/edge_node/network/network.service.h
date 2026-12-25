#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class NetworkService final {
  public:
    static ruvia::task<service::common::Result<void>> queueNetwork(service::middleware::RequestContext& c, std::string_view nodeId, const NetworkBody& body);
};

} // namespace service::edge_node
