#include "service/modules/edge_node/edge_node.service.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <limits>
#include <map>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/edge/edge.port.h"
#include "service/common/types/uuid.h"
#include "service/middleware/auth.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"

namespace service::edge_node {

namespace sql = service::common::database;

namespace {

using Type = ruvia::db_data_type;

ruvia::db_expr nullableText(std::string_view value) {
    return ruvia::db_expr::null_if(ruvia::db_expr::value(value).cast(Type::text), ruvia::db_expr::value("").cast(Type::text));
}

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

ruvia::task<void> EdgeService::syncNode(service::middleware::RequestContext& c, std::string_view nodeId) {
    co_await requireNodeAccess(c, nodeId, "control");
    const auto eventId = co_await db(c).in_transaction([&c, nodeId](ruvia::db_transaction& transaction) {
        return service::common::stageEdgeSnapshot(c, transaction, nodeId, c.userId, true);
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    (void)co_await service::common::queueEdgeSnapshot(c, eventId);
}

ruvia::task<void> EdgeService::reorderNodes(service::middleware::RequestContext& c, const ReorderNodesBody& body) {
    co_await service::middleware::authPort(c).requirePermission(c, c.userId, "iot:edge:edit");
    const auto& entries = body.get<"nodeIds">();
    if (entries.empty() || entries.size() > 1000) {
        service::common::fail(17003, "单次必须排序 1 - 1000 个节点", 400);
    }
    std::map<std::string, std::size_t, std::less<>> requested;
    for (std::size_t index = 0; index < entries.size(); ++index) {
        const auto id = ruvia::uuid::try_parse(entries[index].view());
        if (!id || !requested.emplace(id->to_string(), index).second) {
            service::common::fail(17003, "节点排序列表包含无效或重复的节点 ID", 400);
        }
    }
    const bool reordered = co_await db(c).in_transaction([&requested, &entries](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kEdgeNodeOrder);
        // Match the UUID lock order used by device connection changes. The
        // locked CTE is then read in card order without changing lock order.
        ruvia::db_query locked;
        locked.select({ ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()), ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">()), ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"created_at">()) })
            .from(entities::EdgeNodeEntity::table_name())
            .order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()))
            .lock({ .mode_ = ruvia::db_row_lock::update });
        auto nodes = transaction.repository<entities::EdgeNodeEntity>().query_builder();
        nodes.with("locked_nodes", locked).from_cte("locked_nodes").select({ { "id", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()).cast(Type::text) }, { "sort_order", ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">()) } }).order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"sort_order">())).add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"created_at">()), ruvia::order_direction::desc).add_order_by(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()));
        const auto rows = co_await nodes.get_many();
        std::vector<std::size_t> requestedRows(entries.size());
        std::size_t selected = 0;
        for (std::size_t index = 0; index < rows.size(); ++index) {
            if (const auto found = requested.find(rows[index].get<"id">()); found != requested.end()) {
                requestedRows[found->second] = index;
                ++selected;
            }
        }
        if (selected != entries.size()) {
            service::common::fail(17001, "排序节点不存在", 404);
        }
        if (rows.size() > static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max())) {
            service::common::fail(17003, "节点排序范围过大", 400);
        }
        // Only submitted nodes exchange their existing slots. Normalizing tied
        // ranks preserves every unsubmitted node's position and relative order.
        selected = 0;
        bool changed = false;
        for (std::size_t index = 0; index < rows.size(); ++index) {
            if (requested.contains(rows[index].get<"id">())) {
                changed = changed || requestedRows[selected] != index;
                ++selected;
            }
        }
        if (!changed) {
            co_return false;
        }
        selected = 0;
        for (std::size_t index = 0; index < rows.size(); ++index) {
            const auto source = requested.contains(rows[index].get<"id">())
                ? requestedRows[selected++]
                : index;
            if (rows[source].get<"sort_order">() == static_cast<std::int32_t>(index)) {
                continue;
            }
            auto ordered = transaction.repository<entities::EdgeNodeEntity>().update_builder();
            ordered.set(entities::EdgeNodeEntity::column<"sort_order">().set(static_cast<std::int32_t>(index)))
                .where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(rows[source].get<"id">()).cast(Type::uuid));
            (void)co_await ordered.execute();
        }
        co_return true;
    });
    if (reordered) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
}

ruvia::task<ruvia::model_boxed_array<EdgeGroupDto>> EdgeService::groups(service::middleware::RequestContext& c) {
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

ruvia::task<void> EdgeService::createGroup(service::middleware::RequestContext& c, const EdgeGroupBody& body) {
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
    const auto groupId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    const std::array<std::string_view, 7> queryColumns{ entities::EdgeNodeGroupEntity::column_name<"id">(), entities::EdgeNodeGroupEntity::column_name<"name">(), entities::EdgeNodeGroupEntity::column_name<"parent_id">(), entities::EdgeNodeGroupEntity::column_name<"status">(), entities::EdgeNodeGroupEntity::column_name<"sort_order">(), entities::EdgeNodeGroupEntity::column_name<"remark">(), entities::EdgeNodeGroupEntity::column_name<"created_by">() };
    auto queryBuilder = db(c).repository<entities::EdgeNodeGroupEntity>().insert_builder();
    ruvia::db_values_builder queryValues(queryColumns);
    queryValues.row({ ruvia::db_expr::value(groupId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(name), sql::nullableUuid(parentId), ruvia::db_expr::value(status).cast({ .custom_name_ = "status_enum" }), ruvia::db_expr::value(sortOrder).cast(ruvia::db_data_type::integer), nullableText(remark), ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid) });
    queryBuilder.insert_from(queryColumns, queryValues.query());
    (void)co_await queryBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> EdgeService::updateGroup(service::middleware::RequestContext& c, std::string_view id, const EdgeGroupBody& body) {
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

ruvia::task<void> EdgeService::removeGroup(service::middleware::RequestContext& c, std::string_view id) {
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

ruvia::task<void> EdgeService::setEnrollment(service::middleware::RequestContext& c, std::string_view id, const EnrollmentBody& body) {
    const auto& statusValue = body.get<"status">();
    if (statusValue.view().empty()) {
        service::common::fail(17003, "注册状态不能为空", 400);
    }
    const std::string status(statusValue.view());
    if (status != "approved") {
        service::common::fail(17003, "注册状态无效", 400);
    }
    const std::string name = body.get<"name">() ? std::string(body.get<"name">()->view()) : std::string{};
    std::string_view stage = "database";
    try {
        const auto [key, eventId] = co_await db(c).in_transaction([&c, id, &status, &name](ruvia::db_transaction& transaction) -> ruvia::task<std::pair<std::string, std::string>> {
            auto updateBuilder = transaction.repository<entities::EdgeNodeEntity>().update_builder();
            updateBuilder.set(entities::EdgeNodeEntity::column<"enrollment_status">().set(status)).set(entities::EdgeNodeEntity::column<"name">().set(nullableText(name))).set(entities::EdgeNodeEntity::column<"approved_by">().set(ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid))).set(entities::EdgeNodeEntity::column<"approved_at">().set_now()).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).returning({ entities::EdgeNodeEntity::column<"imei">().select() });
            const auto imei = co_await updateBuilder.get_scalar<std::string>();
            if (!imei) {
                service::common::fail(17001, "边缘节点不存在", 404);
            }
            co_await service::auth::ResourceAcl::grantCreatorManage(
                transaction,
                c.worker_state<service::common::UuidV7State>(),
                c.userId,
                "edge_node",
                id
            );
            auto eventId = co_await service::common::stageEdgeSnapshot(c, transaction, id, c.userId);
            co_return std::pair{ service::message::edge::authKey(*imei), std::move(eventId) };
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        const auto value = std::string(id) + "|" + status;
        stage = "redis";
        (void)co_await redis(c).set(key, value);
        if (status == "approved") {
            try {
                // Approval must be useful without a second manual click. Queue the
                // current device snapshot immediately; the gateway will deliver it
                // as soon as the pending WebSocket becomes an enrolled session.
                (void)co_await service::common::queueEdgeSnapshot(c, eventId);
            } catch (const std::exception& error) {
                // A node may be approved before its first capability projection or
                // before it has any configurable devices. Approval itself must not
                // fail in those compatible/empty cases; the existing heartbeat retry
                // and manual sync endpoint remain available.
                LOG_WARN << "edge enrollment initial config sync skipped: node_id=" << id
                         << " error=" << error.what();
            } catch (...) {
                LOG_WARN << "edge enrollment initial config sync skipped: node_id=" << id
                         << " error=unknown exception";
            }
        }
    } catch (const std::exception& error) {
        LOG_WARN << "edge enrollment update failed: stage=" << stage << " node_id=" << id
                 << " status=" << status << " error=" << error.what();
        throw;
    }
}

ruvia::task<void> EdgeService::removeEnrollment(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    queryBuilder.select({ entities::EdgeNodeEntity::column<"imei">().select(), entities::EdgeNodeEntity::column<"enrollment_status">().select() }).where(entities::EdgeNodeEntity::column<"id">() == id);
    const auto node = co_await queryBuilder.get_first();
    if (!node) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    const auto& imei = node->get<"imei">();
    if (node->get<"enrollment_status">() != "pending") {
        service::common::fail(17008, "只能删除待处理的注册申请", 409);
    }

    co_await db(c).in_transaction([id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        const auto removal = pendingEnrollmentRemoval(transaction, id);
        try {
            if (!co_await removal.get_scalar<std::string>()) {
                service::common::fail(17008, "注册状态已变化，请刷新后重试", 409);
            }
        } catch (const ruvia::db_error& error) {
            // 由采集链路的 ON DELETE RESTRICT 外键拒绝删除仍被引用的注册申请。
            if (error.kind() != ruvia::db_error_kind::foreign_key_violation) {
                throw;
            }
            service::common::fail(17008, "注册申请仍被采集链路引用，无法删除", 409);
        }
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    const std::array<std::string, 7> keys{
        service::message::edge::authKey(imei),
        service::message::edge::sessionKey(id),
        service::message::edge::metadataKey(id),
        service::message::edge::egressKey(id),
        service::message::edge::configKey(id),
        service::message::edge::configRevisionKey(id),
        service::message::edge::ioStateKey(id),
    };
    for (const auto& key : keys) {
        (void)co_await redis(c).del(key);
    }
    // 删除节点会级联删除 edge_task，固件可能失去引用；通知固件回收重算最近截止时间。
    co_await scheduleFirmwareCleanup(c, "remove-enrollment");
}

ruvia::task<void> EdgeService::renameNode(service::middleware::RequestContext& c, std::string_view id, const NodeNameBody& body) {
    co_await requireNodeAccess(c, id, "write");
    const auto& nameValue = body.get<"name">();
    if (nameValue.view().empty()) {
        service::common::fail(17003, "节点名称不能为空", 400);
    }
    const std::string name(nameValue.view());
    const bool renamed = co_await db(c).in_transaction([id, &name](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        auto currentBuilder = transaction.repository<entities::EdgeNodeEntity>().query_builder();
        currentBuilder.select({ entities::EdgeNodeEntity::column<"name">().select() }).where(entities::EdgeNodeEntity::column<"id">() == id).lock(ruvia::db_lock_options{});
        const auto current = co_await currentBuilder.get_first();
        if (!current) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        if (!current->is_null<"name">() && current->get<"name">() == name) {
            co_return false;
        }
        auto updateBuilder = transaction.repository<entities::EdgeNodeEntity>().update_builder();
        updateBuilder.set(entities::EdgeNodeEntity::column<"name">().set(name)).set(entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(entities::EdgeNodeEntity::column<"id">() == id);
        if ((co_await updateBuilder.execute()).affected_rows() == 0) {
            service::common::fail(17001, "边缘节点不存在", 404);
        }
        co_return true;
    });
    if (renamed) {
        co_await service::system::OutboxService::notifyCommitted(c);
    }
}

ruvia::task<void> EdgeService::setNodeGroup(service::middleware::RequestContext& c, std::string_view id, const NodeGroupBody& body) {
    co_await requireNodeAccess(c, id, "write");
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
