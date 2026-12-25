#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"

namespace service::protocol::internal {

// 返回实际改变通道预留的节点；设备投影统一由 Projection 发布。
ruvia::task<service::common::Result<std::optional<std::string>>> validateConfigChange(
    middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view id,
    std::string_view protocol,
    std::string_view stored,
    const ruvia::json_value& patch,
    const std::vector<std::string>& nodeIds
);

} // namespace service::protocol::internal
