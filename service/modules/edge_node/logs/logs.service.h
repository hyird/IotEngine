#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class LogService final {
  public:
    static std::int64_t resolveLogsLimit(const LogsQuery& query) noexcept;

    static ruvia::task<LogsDto> logSnapshot(service::middleware::RequestContext& c, std::string_view nodeId, const LogsQuery& query);

    static ruvia::task<void> capture(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<void> setLogLevel(service::middleware::RequestContext& c, std::string_view nodeId, const LogLevelBody& body);
};

} // namespace service::edge_node
