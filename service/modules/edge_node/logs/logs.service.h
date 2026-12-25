#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.types.h"

namespace service::edge_node {

class LogService final {
  public:
    static std::int64_t resolveLogsLimit(const LogsQuery& query) noexcept;

    static ruvia::task<service::common::Result<LogsDto>> logSnapshot(service::middleware::RequestContext& c, std::string_view nodeId, const LogsQuery& query);

    static ruvia::task<service::common::Result<void>> capture(service::middleware::RequestContext& c, std::string_view nodeId);

    static ruvia::task<service::common::Result<void>> setLogLevel(service::middleware::RequestContext& c, std::string_view nodeId, const LogLevelBody& body);
};

} // namespace service::edge_node
