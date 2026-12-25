#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class IoService final {
  public:
    static ruvia::task<service::common::Result<IoStateDto>> ioState(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<service::common::Result<TaskDto>> controlIo(service::middleware::RequestContext& c, std::string_view nodeId, const IoControlBody& body);
};

} // namespace service::edge_node
