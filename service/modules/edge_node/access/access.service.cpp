#include "service/modules/edge_node/access/access.service.h"

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/entities/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.error.h"
#include "service/modules/edge_node/expression.internal.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::edge_node {

using Type = ruvia::db_data_type;

ruvia::task<service::common::Result<void>> EdgeAccessService::applyEdgeNodeScope(service::middleware::RequestContext& c, ruvia::db_query_builder<service::entities::EdgeNodeEntity>& builder) {
    if (c.userId.empty()) {
        co_return service::common::Result<void>{};
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    if (actor->superadmin) {
        co_return service::common::Result<void>{};
    }
    const auto pendingMatch = service::entities::EdgeNodeEntity::column<"enrollment_status">("node").to_expr() == "pending";
    const auto approverMatch = service::entities::EdgeNodeEntity::column<"approved_by">("node").to_expr() == ruvia::db_expr::value(actor->userId).cast(Type::uuid);
    const auto grantMatch = ruvia::db_expr::binary(service::entities::EdgeNodeEntity::column<"id">("node").to_expr().cast(Type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(*actor, "edge_node", "read")))
                                .is_true();
    builder.and_where((pendingMatch || approverMatch) || grantMatch);
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> EdgeAccessService::requireNodeAccess(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view requiredAction) {
    if (!ruvia::uuid::try_parse(nodeId)) {
        co_return service::common::err(kNotFoundErrorCode, "边缘节点不存在", 404);
    }
    if (c.userId.empty()) {
        co_return service::common::Result<void>{};
    }
    auto nodeBuilder = db(c).repository<service::entities::EdgeNodeEntity>().query_builder();
    nodeBuilder.select({
                           service::entities::EdgeNodeEntity::column<"enrollment_status">().select(),
                           { "approved_by", ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"approved_by">()).cast(Type::text) },
                       })
        .where(ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    const auto node = co_await nodeBuilder.get_first();
    if (!node) {
        co_return service::common::err(kNotFoundErrorCode, "边缘节点不存在", 404);
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    if (actor->superadmin) {
        co_return service::common::Result<void>{};
    }
    const auto status = node->get<"enrollment_status">();
    const auto approvedBy = node->is_null<"approved_by">() ? std::string_view{} : std::string_view(node->get<"approved_by">());
    if ((requiredAction == "read" && status == "pending") ||
        (!approvedBy.empty() && approvedBy == actor->userId) ||
        co_await service::auth::ResourceAcl::hasAccess(c, *actor, "edge_node", nodeId, requiredAction)) {
        co_return service::common::Result<void>{};
    }
    co_return service::common::err(kPermissionDeniedErrorCode, "没有边缘节点操作权限", 403);
}

ruvia::task<service::common::Result<void>> EdgeAccessService::requireNodeCapability(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view key, std::string_view feature) {
    auto queryBuilder = db(c).repository<service::entities::EdgeNodeEntity>().query_builder();
    queryBuilder.select({ service::entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"capability">()), key)) } }).where(ruvia::db_expr::column(service::entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    const auto node = co_await queryBuilder.get_first<entities::NodeCapability>();
    if (!node) {
        co_return service::common::err(17001, "边缘节点不存在", 404);
    }
    if (node->get<"enrollment_status">() != "approved") {
        co_return service::common::err(17002, "边缘节点尚未批准注册", 409);
    }
    if (!node->get<"capability">()) {
        co_return service::common::err(17004, std::string(feature) + "不可用", 409);
    }
    co_return service::common::Result<void>{};
}

} // namespace service::edge_node
