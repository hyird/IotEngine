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
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.error.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::edge_node {

using Type = ruvia::db_data_type;

ruvia::db_expr textDefault(const ruvia::db_expr& value, std::string_view fallback) {
    return ruvia::db_expr::coalesce({ value, ruvia::db_expr::value(fallback).cast(Type::text) });
}

ruvia::db_expr booleanText(const ruvia::db_expr& value) {
    const auto normalized = ruvia::db_expr::call("lower", { textDefault(value) });
    const auto trueValue = ruvia::db_expr::value(true).cast(Type::boolean);
    const auto falseValue = ruvia::db_expr::value(false).cast(Type::boolean);
    return ruvia::db_expr::case_when({ { normalized == ruvia::db_expr::value("true").cast(Type::text), trueValue }, { normalized == ruvia::db_expr::value("t").cast(Type::text), trueValue }, { normalized == ruvia::db_expr::value("1").cast(Type::text), trueValue } }, falseValue);
}

ruvia::db_expr safeBigInt(const ruvia::db_expr& value, std::int64_t fallback) {
    const auto text = textDefault(value);
    const auto valid = ruvia::pg_expr::regex(text, "^-?[0-9]{1,18}$");
    return ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { valid, ruvia::db_expr(text).cast(Type::big_int) } }), ruvia::db_expr::value(fallback).cast(Type::big_int) });
}

ruvia::task<void> applyEdgeNodeScope(service::middleware::RequestContext& c, ruvia::db_query_builder<entities::EdgeNodeEntity>& builder) {
    if (c.userId.empty()) {
        co_return;
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (actor.superadmin) {
        co_return;
    }
    const auto pendingMatch = entities::EdgeNodeEntity::column<"enrollment_status">("node").to_expr() == "pending";
    const auto approverMatch = entities::EdgeNodeEntity::column<"approved_by">("node").to_expr() == ruvia::db_expr::value(actor.userId).cast(Type::uuid);
    const auto grantMatch = ruvia::db_expr::binary(entities::EdgeNodeEntity::column<"id">("node").to_expr().cast(Type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read")))
                                .is_true();
    builder.and_where((pendingMatch || approverMatch) || grantMatch);
}

ruvia::task<void> requireNodeAccess(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view requiredAction) {
    if (!ruvia::uuid::try_parse(nodeId)) {
        service::common::fail(kNotFoundErrorCode, "边缘节点不存在", 404);
    }
    if (c.userId.empty()) {
        co_return;
    }
    auto nodeBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    nodeBuilder.select({
                           entities::EdgeNodeEntity::column<"enrollment_status">().select(),
                           { "approved_by", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"approved_by">()).cast(Type::text) },
                       })
        .where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    const auto node = co_await nodeBuilder.get_first();
    if (!node) {
        service::common::fail(kNotFoundErrorCode, "边缘节点不存在", 404);
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (actor.superadmin) {
        co_return;
    }
    const auto status = node->get<"enrollment_status">();
    const auto approvedBy = node->is_null<"approved_by">() ? std::string_view{} : std::string_view(node->get<"approved_by">());
    if ((requiredAction == "read" && status == "pending") ||
        (!approvedBy.empty() && approvedBy == actor.userId) ||
        co_await service::auth::ResourceAcl::hasAccess(c, actor, "edge_node", nodeId, requiredAction)) {
        co_return;
    }
    service::common::fail(kPermissionDeniedErrorCode, "没有边缘节点操作权限", 403);
}

ruvia::task<void> requireNodeCapability(service::middleware::RequestContext& c, std::string_view nodeId, std::string_view key, std::string_view feature) {
    auto queryBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    queryBuilder.select({ entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "capability", booleanText(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">()), key)) } }).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    const auto node = co_await queryBuilder.get_first<entities::NodeCapability>();
    if (!node) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    if (node->get<"enrollment_status">() != "approved") {
        service::common::fail(17002, "边缘节点尚未批准注册", 409);
    }
    if (!node->get<"capability">()) {
        service::common::fail(17004, std::string(feature) + "不可用", 409);
    }
}

} // namespace service::edge_node
