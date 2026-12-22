#include "service/modules/edge_node/group/group.service.h"

#include <array>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/expression.internal.h"
#include "service/modules/system/outbox/outbox.service.h"

namespace service::edge_node {

namespace sql = service::common::database;

namespace {

using Type = ruvia::db_data_type;

ruvia::task<void> validateGroupParent(service::middleware::RequestContext& c, std::string_view parentId, std::string_view groupId) {
    if (parentId.empty()) {
        co_return;
    }
    if (parentId == groupId) {
        service::common::fail(17006, "上级分组不能是自身", 409);
    }
    auto parentBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
    parentBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(parentId).cast(Type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    if (!co_await parentBuilder.get_exists()) {
        service::common::fail(17001, "上级分组不存在", 404);
    }
    if (!groupId.empty()) {
        ruvia::db_query roots;
        roots.select(entities::EdgeNodeGroupEntity::column<"id">("root").to_expr())
            .from(entities::EdgeNodeGroupEntity::table_name(), "root")
            .where(entities::EdgeNodeGroupEntity::column<"parent_id">("root").to_expr() == ruvia::db_expr::value(groupId).cast(Type::uuid))
            .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("root").is_null());
        ruvia::db_query descendants;
        descendants.select(entities::EdgeNodeGroupEntity::column<"id">("child").to_expr())
            .from(entities::EdgeNodeGroupEntity::table_name(), "child")
            .join(ruvia::db_join_type::inner, "descendants", "parent", entities::EdgeNodeGroupEntity::column<"parent_id">("child") == entities::EdgeNodeGroupEntity::column<"id">("parent"))
            .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("child").is_null());
        roots.combine(ruvia::db_set_operation::union_all, descendants);
        auto cycleBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder("descendants");
        cycleBuilder.with("descendants", roots, { .recursive_ = true }).select({ entities::EdgeNodeGroupEntity::column_name<"id">() }).from_cte("descendants").where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(parentId).cast(Type::uuid));
        if (co_await cycleBuilder.get_exists()) {
            service::common::fail(17006, "不能把分组移动到自己的子分组", 409);
        }
    }
}

} // namespace

ruvia::task<ruvia::model_boxed_array<EdgeGroupDto>> EdgeGroupService::groups(service::middleware::RequestContext& c) {
    const auto groupId = entities::EdgeNodeGroupEntity::column<"id">("group_item").to_expr();
    const auto parentId = entities::EdgeNodeGroupEntity::column<"parent_id">("group_item").to_expr();
    const auto name = entities::EdgeNodeGroupEntity::column<"name">("group_item").to_expr();
    const auto status = entities::EdgeNodeGroupEntity::column<"status">("group_item").to_expr();
    const auto sortOrder = entities::EdgeNodeGroupEntity::column<"sort_order">("group_item").to_expr();
    const auto remark = entities::EdgeNodeGroupEntity::column<"remark">("group_item").to_expr();
    auto queryBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder("group_item");
    queryBuilder.select({ { "id", ruvia::db_expr(groupId).cast(ruvia::db_data_type::text) }, { "name", name }, { "parent_id", ruvia::db_expr::coalesce({ ruvia::db_expr(parentId).cast(ruvia::db_data_type::text), ruvia::db_expr::value("").cast(ruvia::db_data_type::text) }) }, { "status", status }, { "sort_order", sortOrder }, { "remark", ruvia::db_expr::coalesce({ remark, ruvia::db_expr::value("").cast(ruvia::db_data_type::text) }) }, { "node_count", ruvia::db_expr::count(entities::EdgeNodeEntity::column<"id">("node").to_expr()) } }).join<entities::EdgeNodeEntity>(ruvia::db_join_type::left, "node", (entities::EdgeNodeEntity::column<"group_id">("node").to_expr() == groupId)).where(entities::EdgeNodeGroupEntity::column<"deleted_at">("group_item").is_null()).group_by({ groupId, name, parentId, status, sortOrder, remark }).order_by(sortOrder).add_order_by(groupId);
    const auto rows = co_await queryBuilder.get_many<entities::EdgeGroupSummary>();
    ruvia::model_boxed_array<EdgeGroupDto> result{};
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"id">(row.get<"id">());
        item.set<"name">(row.get<"name">());
        item.set<"parentId">(row.get<"parent_id">());
        item.set<"status">(row.get<"status">());
        item.set<"sortOrder">(row.get<"sort_order">());
        item.set<"remark">(row.get<"remark">());
        item.set<"nodeCount">(row.get<"node_count">());
    }
    co_return result;
}

ruvia::task<void> EdgeGroupService::createGroup(service::middleware::RequestContext& c, const EdgeGroupBody& body) {
    const auto name = std::string(body.get<"name">().view());
    const auto parentId = body.get<"parentId">()
        ? std::string(body.get<"parentId">()->view())
        : std::string{};
    co_await validateGroupParent(c, parentId, {});
    auto duplicateBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
    duplicateBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">()) == name).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    if (co_await duplicateBuilder.get_exists()) {
        service::common::fail(17002, "边缘节点分组名称已存在", 409);
    }
    const auto status = body.get<"status">()
        ? std::string(body.get<"status">()->view())
        : std::string{ "enabled" };
    const auto sortOrder = body.get<"sortOrder">();
    const auto remark = body.get<"remark">()
        ? std::string(body.get<"remark">()->view())
        : std::string{};
    const auto groupId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const std::array<std::string_view, 7> queryColumns{ entities::EdgeNodeGroupEntity::column_name<"id">(), entities::EdgeNodeGroupEntity::column_name<"name">(), entities::EdgeNodeGroupEntity::column_name<"parent_id">(), entities::EdgeNodeGroupEntity::column_name<"status">(), entities::EdgeNodeGroupEntity::column_name<"sort_order">(), entities::EdgeNodeGroupEntity::column_name<"remark">(), entities::EdgeNodeGroupEntity::column_name<"created_by">() };
    auto queryBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().insert_builder();
    ruvia::db_values_builder queryValues(queryColumns);
    queryValues.row({ ruvia::db_expr::value(groupId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(name), sql::nullableUuid(parentId), ruvia::db_expr::value(status).cast({ .custom_name_ = "status_enum" }), ruvia::db_expr::value(sortOrder).cast(ruvia::db_data_type::integer), nullableText(remark), ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid) });
    queryBuilder.insert_from(queryColumns, queryValues.query());
    (void)co_await queryBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> EdgeGroupService::updateGroup(service::middleware::RequestContext& c, std::string_view id, const EdgeGroupBody& body) {
    auto currentBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
    currentBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    if (!co_await currentBuilder.get_exists()) {
        service::common::fail(17001, "边缘节点分组不存在", 404);
    }
    const auto name = std::string(body.get<"name">().view());
    const auto parentId = body.get<"parentId">()
        ? std::string(body.get<"parentId">()->view())
        : std::string{};
    co_await validateGroupParent(c, parentId, id);
    auto duplicateBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
    duplicateBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"name">()) == name).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) != ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    if (co_await duplicateBuilder.get_exists()) {
        service::common::fail(17002, "边缘节点分组名称已存在", 409);
    }
    const auto status = body.get<"status">()
        ? std::string(body.get<"status">()->view())
        : std::string{ "enabled" };
    const auto sortOrder = body.get<"sortOrder">();
    const auto remark = body.get<"remark">()
        ? std::string(body.get<"remark">()->view())
        : std::string{};
    auto queryBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().update_builder();
    queryBuilder.set(entities::EdgeNodeGroupEntity::column<"name">().set(name)).set(entities::EdgeNodeGroupEntity::column<"parent_id">().set(sql::nullableUuid(parentId))).set(entities::EdgeNodeGroupEntity::column<"status">().set(ruvia::db_expr::value(status).cast({ .custom_name_ = "status_enum" }))).set(entities::EdgeNodeGroupEntity::column<"sort_order">().set(ruvia::db_expr::value(sortOrder).cast(ruvia::db_data_type::integer))).set(entities::EdgeNodeGroupEntity::column<"remark">().set(nullableText(remark))).set(entities::EdgeNodeGroupEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    (void)co_await queryBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> EdgeGroupService::removeGroup(service::middleware::RequestContext& c, std::string_view id) {
    auto currentBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
    currentBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
    if (!co_await currentBuilder.get_exists()) {
        service::common::fail(17001, "边缘节点分组不存在", 404);
    }

    const auto targetId = entities::EdgeNodeGroupEntity::column<"id">("target").to_expr();
    ruvia::db_query child;
    child.select(ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer))
        .from(entities::EdgeNodeGroupEntity::table_name(), "child")
        .where(entities::EdgeNodeGroupEntity::column<"parent_id">("child").to_expr() == targetId)
        .and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("child").is_null())
        .limit(1);
    ruvia::db_query node;
    node.select(ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer))
        .from(entities::EdgeNodeEntity::table_name(), "node")
        .where(entities::EdgeNodeEntity::column<"group_id">("node").to_expr() == targetId)
        .limit(1);
    auto removalBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().update_builder("target");
    removalBuilder.set(entities::EdgeNodeGroupEntity::column<"deleted_at">().set_now()).set(entities::EdgeNodeGroupEntity::column<"updated_at">().set_now()).where(targetId == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(entities::EdgeNodeGroupEntity::column<"deleted_at">("target").is_null()).and_where(ruvia::db_predicate::not_exists(child)).and_where(ruvia::db_predicate::not_exists(node));
    const auto removed = co_await removalBuilder.execute();
    if (removed.affected_rows() == 0) {
        service::common::fail(17004, "请先移除子分组和边缘节点", 409);
    }
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> EdgeGroupService::setNodeGroup(service::middleware::RequestContext& c, std::string_view id, const NodeGroupBody& body) {
    co_await EdgeAccessService::requireNodeAccess(c, id, "write");
    const auto& maybeGroup = body.get<"groupId">();
    if (!maybeGroup) {
        service::common::fail(17003, "节点分组参数不能为空", 400);
    }
    const std::string groupId(maybeGroup->view());
    if (!groupId.empty()) {
        auto groupBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().query_builder();
        groupBuilder.where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"id">()) == ruvia::db_expr::value(groupId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"status">()) == ruvia::db_expr::value("enabled").cast({ .custom_name_ = "status_enum" })).and_where(ruvia::db_expr::column(entities::EdgeNodeGroupEntity::column_name<"deleted_at">()).is_null());
        if (!co_await groupBuilder.get_exists()) {
            service::common::fail(17001, "边缘节点分组不存在或已停用", 404);
        }
    }
    auto updateBuilder = db(c).repository<entities::EdgeNodeEntity>().update_builder();
    updateBuilder.set(entities::EdgeNodeEntity::column<"group_id">().set(sql::nullableUuid(groupId))).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
    if ((co_await updateBuilder.execute()).affected_rows() == 0) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    co_await service::system::OutboxService::notifyCommitted(c);
}

} // namespace service::edge_node
