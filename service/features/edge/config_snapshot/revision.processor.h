#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/json_value.h>

#include "service/common/database/expression.h"
#include "service/features/edge/config_snapshot/config_snapshot.entity.h"
#include "service/features/edge/config_snapshot/config_snapshot.types.h"
#include "service/features/edge/config_snapshot/status.internal.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"

namespace service::edge::config::detail {

enum class Recovery { None,
                      Redeliver,
                      Rebuild };

// 目标版本与节点实际版本、数据库当前配置不一致时如何恢复。内容过期或从未生成快照的版本
// 不能沿用原版本号；节点已拒绝的内容不自动重试。
Recovery planRecovery(const persistence::DesiredConfiguration& desired, const NodeConfiguration& current);

ruvia::db_predicate capabilityEnabled();

ruvia::db_expr withConfig(const ruvia::db_expr& status, const ruvia::db_expr& fields);

// 以下写入都要求调用方已锁定节点行。
template <typename Database>
auto nextRevisionQuery(Database&& database, std::string_view nodeId) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using ruvia::db_data_type;
    using ruvia::db_expr;
    using service::common::database::text;
    const auto status = Node::column<"status">().to_expr();
    const auto desired = configVersion(status, "desiredVersion");
    const auto nowMilliseconds = (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()) * db_expr::value(std::int64_t{ 1000 })).cast(db_data_type::big_int);
    const auto increment = db_expr::value(std::int64_t{ 1 });
    const auto revision = db_expr::greatest({ nowMilliseconds, desired + increment, configVersion(status, "activeVersion") + increment });
    auto update = database.template repository<Node>().update_builder();
    update.set(Node::column<"status">().set(withConfig(status, ruvia::pg_expr::jsonb_build_object({ text("desiredVersion"), revision, text("state"), text("pending"), text("message"), text("") }))))
        .set(Node::column<"updated_at">().set_now())
        .where(Node::column<"id">() == nodeId)
        .returning({ { "revision", desired } });
    return update;
}

template <typename Database>
auto desiredQuery(Database&& database, std::string_view nodeId) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using Revision = persistence::EdgeConfigRevisionEntity;
    const auto status = Node::column<"status">("node").to_expr();
    const auto desired = configVersion(status, "desiredVersion");
    auto query = database.template repository<Node>().query_builder("node");
    query.select({
                     Node::column<"capability">("node").select(),
                     { "desired_revision", desired },
                     { "active_revision", configVersion(status, "activeVersion") },
                     { "state", configState(status) },
                     Revision::column<"content_sha256">("revision").select(),
                     Revision::column<"delivery_generation">("revision").select(),
                 })
        .template join<Revision>(ruvia::db_join_type::left, "revision", (Revision::column<"node_id">("revision") == Node::column<"id">("node")) && (Revision::column<"revision">("revision").to_expr() == desired))
        .where(Node::column<"id">("node") == nodeId)
        .and_where(Node::column<"enrollment_status">("node") == "approved")
        .and_where(capabilityEnabled());
    return query;
}

template <typename Database>
auto configStateQuery(Database&& database, std::string_view nodeId, std::string_view state, std::string_view message) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using service::common::database::text;
    auto update = database.template repository<Node>().update_builder();
    update.set(Node::column<"status">().set(withConfig(Node::column<"status">().to_expr(), ruvia::pg_expr::jsonb_build_object({ text("state"), text(state), text("message"), text(message) }))))
        .set(Node::column<"updated_at">().set_now())
        .where(Node::column<"id">() == nodeId);
    return update;
}

} // namespace service::edge::config::detail
