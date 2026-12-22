#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class DtuService final {
  public:
    static ruvia::task<std::string> dtuChannels(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<void> saveDtuChannel(service::middleware::RequestContext& c, std::string_view nodeId, const DtuChannelBody& body);

    static ruvia::task<void> deleteDtuChannel(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view channelId);
};

} // namespace service::edge_node
