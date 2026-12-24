#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"

namespace service::protocol::internal {

// 同一事务中由协议配置联动更新的 MQTT 地址或 IO 通道预留。
struct BindingChanges final {
    std::vector<std::string> devices;
    std::optional<std::string> ioNodes;
};

ruvia::task<BindingChanges> validateConfigChange(
    middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view id,
    std::string_view protocol,
    std::string_view stored,
    const ruvia::json_value& patch,
    const std::vector<std::string>& nodeIds
);

} // namespace service::protocol::internal
