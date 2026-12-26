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

#include "service/common/http/http.h"
#include "service/entities/protocol.entity.h"
#include "service/middleware/request_context.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol::internal {

ruvia::task<service::common::Result<std::string>> ownedProtocol(middleware::RequestContext& c, std::string_view id, ruvia::db_transaction* transaction = nullptr);

service::common::Result<void> validateNewConfig(middleware::RequestContext& c, std::string_view protocol, const ruvia::json_value& config);

service::entities::ProtocolConfigEntity configurationForInsert(const CreateProtocolBody& body);

ruvia::task<service::common::Result<service::entities::ProtocolConfigEntity>> lockConfig(ruvia::db_transaction& transaction, std::string_view id);

struct References final {
    std::string devices;
    std::vector<std::string> nodes;
};

ruvia::task<References> references(ruvia::db_transaction& transaction, std::string_view configId);

struct Projection final {
    std::string devices;
    std::vector<std::string> events;

    void notify(middleware::RequestContext& c, std::string_view id) const;
    ruvia::task<void> deliver(middleware::RequestContext& c, std::string_view id) const;
};

// 只在事务内更新并暂存事件；提交成功后再投影遥测和派发边缘快照。
ruvia::task<service::common::Result<Projection>> stageUpdate(
    middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view id,
    std::span<const ruvia::db_assignment> changes,
    std::optional<References> bindings = std::nullopt
);

} // namespace service::protocol::internal
