#pragma once

#include <cstddef>
#include <cstdint>
#include <google/protobuf/message_lite.h>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/edge/edge.message.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"

namespace service::edge_node {

class EdgeOperationService final {
  public:
    static std::string binary(const std::uint8_t* data, std::size_t size);

    static ruvia::task<void> queueControl(service::middleware::RequestContext& context, std::string_view nodeId, service::message::edge::NodeOperation operation, const google::protobuf::MessageLite& request);

    static ruvia::task<std::optional<entities::NodeResultRecord>> requestNodeResult(service::middleware::RequestContext& c, std::string_view nodeId, service::message::edge::NodeOperation operation, const google::protobuf::MessageLite& request, const std::string& key);
};

} // namespace service::edge_node
