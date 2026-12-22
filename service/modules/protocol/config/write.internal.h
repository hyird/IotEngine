#pragma once

#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/protocol/protocol.tables.entity.h"

namespace service::protocol::internal {

ruvia::task<std::string> ownedProtocol(middleware::RequestContext& c, std::string_view id, ruvia::db_transaction* transaction = nullptr);

void validateNewConfig(middleware::RequestContext& c, std::string_view protocol, const ruvia::json_value& config);

ruvia::task<entities::ProtocolConfigEntity> lockConfig(ruvia::db_transaction& transaction, std::string_view id);

ruvia::task<std::vector<std::string>> edgeNodeReferences(ruvia::db_transaction& transaction, std::string_view configId);

// 只在事务内更新并暂存事件；提交成功后再投影遥测和派发边缘快照。
ruvia::task<std::vector<std::string>> stageUpdate(
    middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view id,
    std::span<const ruvia::db_assignment> changes,
    std::optional<std::vector<std::string>> nodeIds = std::nullopt
);

ruvia::task<void> publishUpdate(middleware::RequestContext& c, std::string_view id, const std::vector<std::string>& events);

} // namespace service::protocol::internal
