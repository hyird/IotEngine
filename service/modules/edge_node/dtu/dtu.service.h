#pragma once

#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class DtuService final {
  public:
    static ruvia::task<service::common::Result<DtuChannelsDto>> dtuChannels(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<service::common::Result<void>> saveDtuChannel(service::middleware::RequestContext& c, std::string_view nodeId, const DtuChannelBody& body);

    static ruvia::task<service::common::Result<void>> deleteDtuChannel(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view channelId);
};

} // namespace service::edge_node
