#include "service/modules/edge_node/edge_node.service.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
#include <optional>
#include <set>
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
#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"
#include "service/middleware/auth.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/enrollment.internal.h"
#include "service/modules/edge_node/firmware/firmware.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::edge_node {

using Type = ruvia::db_data_type;

namespace {

using Node = service::entities::EdgeNodeEntity;
using Expr = ruvia::db_expr;
namespace sql = service::common::database;

// 链路展示名和访问范围都依赖所属节点。与更名/批准同一条语句取回受影响的链路。
Expr linkedIds(std::string_view nodeId) {
    using Link = service::entities::LinkEntity;
    ruvia::db_query links;
    links.select(Expr::aggregate("string_agg", { sql::text(Link::column<"id">().to_expr()), sql::text(",") }))
        .from(Link::table_name())
        .where(Link::column<"edge_node_id">() == nodeId)
        .and_where(Link::column<"deleted_at">().is_null());
    return Expr::coalesce({ Expr::subquery(links), sql::text("") });
}

void nodeChanged(service::middleware::RequestContext& c, std::string_view id, std::string_view links) {
    common::changed(c, message::live::topic::kEdge, id);
    if (!links.empty()) {
        common::changed(c, message::live::topic::kLink, links);
    }
}

// Equal ranks would be sorted by created_at and id again. Stop renumbering at
// the first gap that can absorb the ties without moving the next card.
ruvia::task<ruvia::db_query> normalizedSlots(ruvia::db_transaction& transaction, std::int32_t first, std::int32_t last) {
    const auto rank = Node::column<"sort_order">("source").to_expr();
    const std::array<ruvia::db_order_term, 1> byRank{ { { rank } } };
    ruvia::db_query positions;
    positions.select({ rank, (Expr::call("row_number").over({ .order_by_ = byRank }) - 1 + sql::integer(first)).as("position") })
        .from(Node::table_name(), "source")
        .where(rank >= sql::integer(first));
    auto boundary = transaction.repository<Node>().query_builder("candidate");
    const auto candidate = Node::column<"sort_order">("candidate").to_expr();
    const auto position = Expr::table_column("candidate", "position");
    const auto overflow = position > Expr::value((std::numeric_limits<std::int32_t>::max)());
    boundary.with("positions", positions)
        .from_cte("positions")
        .select({ { "sort_order", candidate }, { "overflow", overflow } })
        .where((candidate > sql::integer(last) && candidate >= position) || overflow)
        .order_by(Node::column<"sort_order">("candidate").asc());
    const auto end = co_await boundary.get_first<entities::NodeOrderBoundary>();
    // Reaching the tail is fine. Only exhausting the integer range requires
    // compaction from zero.
    const bool compact = end && end->get<"overflow">();
    const auto start = compact ? 0 : first;
    const std::array<ruvia::db_order_term, 3> order{ {
        { rank },
        { Node::column<"created_at">("source").to_expr(), ruvia::order_direction::desc },
        { Node::column<"id">("source").to_expr() },
    } };
    ruvia::db_query ranked;
    ranked.select({ Node::column<"id">("source").to_expr(), (Expr::call("row_number").over({ .order_by_ = order }) - 1 + sql::integer(start)).as("position") })
        .from(Node::table_name(), "source");
    ranked.where(rank >= sql::integer(start));
    if (end && !compact) {
        ranked.and_where(rank < sql::integer(end->get<"sort_order">()));
    }
    ruvia::db_query slots;
    const auto replacement = Expr::table_column("incoming", "id");
    const auto original = Expr::table_column("ranked", "id");
    slots.select({ Expr::coalesce({ replacement, original }).as("id"), Expr::table_column("ranked", "position") })
        .from(ranked, "ranked")
        .join(ruvia::db_join_type::left, "incoming", "incoming", original == Expr::table_column("incoming", "slot"));
    co_return slots;
}

ruvia::task<service::common::Result<std::vector<std::string>>> reorderSlots(ruvia::db_transaction& transaction, const std::vector<std::string>& ids) {
    co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kEdgeNodeOrder);
    auto nodes = transaction.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<Node>();
    ruvia::db_query peer;
    peer.select(sql::integer(1))
        .from(Node::table_name(), "peer")
        .where(Node::column<"sort_order">("peer").to_expr() == Node::column<"sort_order">("n").to_expr() && Node::column<"id">("peer").to_expr() != Node::column<"id">("n").to_expr());
    auto query = nodes.query_builder("n");
    query.select({ Node::column<"id">("n").select(), Node::column<"sort_order">("n").select(), { "tied", ruvia::db_predicate::exists(peer) } })
        .where(Node::column<"id">("n").in(ids))
        .order_by(Node::column<"sort_order">("n").asc())
        .add_order_by(Node::column<"created_at">("n").desc())
        .add_order_by(Node::column<"id">("n").asc());
    const auto rows = co_await query.get_many<entities::NodeOrderSlot>();
    if (rows.size() != ids.size()) {
        co_return service::common::err(17001, "排序节点不存在", 404);
    }
    bool changed = false;
    bool tied = false;
    for (std::size_t i = 0; i < rows.size(); ++i) {
        if (rows[i].get<"id">() != ids[i]) {
            changed = true;
            tied |= rows[i].get<"tied">();
        }
    }
    if (!changed) {
        co_return std::vector<std::string>{};
    }

    ruvia::db_query incoming;
    for (std::size_t i = 0; i < rows.size(); ++i) {
        incoming.values({ sql::uuid(ids[i]), tied ? sql::uuid(rows[i].get<"id">()) : sql::integer(rows[i].get<"sort_order">()) });
    }
    const std::array<ruvia::borrowed_text, 2> columns{ { "id", tied ? "slot" : "position" } };
    auto update = nodes.update_builder("target");
    update.with("incoming", incoming, { .columns_ = columns });
    if (tied) {
        update.with("normalized", co_await normalizedSlots(transaction, rows.front().get<"sort_order">(), rows.back().get<"sort_order">()));
    }

    // Lock in the same UUID order as connection changes. Count submitted rows
    // under lock so a concurrent deletion cannot leave a partial permutation.
    const auto id = Node::column<"id">("current_node").to_expr();
    const auto rank = Node::column<"sort_order">("current_node").to_expr();
    const auto position = Expr::table_column("slots", "position");
    ruvia::db_query locked;
    locked.select({ id, position })
        .from(Node::table_name(), "current_node")
        .join(ruvia::db_join_type::inner, tied ? "normalized" : "incoming", "slots", id == Expr::table_column("slots", "id"))
        .order_by(id)
        .lock({ .mode_ = ruvia::db_row_lock::update });
    ruvia::db_query count;
    count.select(Expr::count()).from("locked");
    if (tied) {
        locked.where(rank != position || Node::column<"id">("current_node").in(ids));
        count.where(Node::column<"id">("locked").in(ids));
    }
    const auto next = Expr::table_column("locked", "position");
    update.with("locked", locked).set(Node::column<"sort_order">().set(next.cast(Type::integer)));
    ruvia::pg_write_query_builder(update).update_from_cte("locked");
    update.where(Node::column<"id">("target").to_expr() == Expr::table_column("locked", "id"))
        .and_where(Node::column<"sort_order">("target").to_expr() != next)
        .and_where(Expr::subquery(count) == Expr::value(static_cast<std::int64_t>(ids.size())))
        .returning({ Node::column<"id">("target").select() });
    auto reordered = co_await update.get_scalars<std::string>();
    if (reordered.empty()) {
        co_return service::common::err(17001, "排序节点不存在", 404);
    }
    co_return reordered;
}

} // namespace

ruvia::task<service::common::Result<void>> EdgeNodeService::syncNode(service::middleware::RequestContext& c, std::string_view nodeId) {
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, nodeId, "control"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    auto eventId = co_await infra::database::commitAndNotify(
        infra::database::onRow<Node>(c, nodeId),
        [&](ruvia::db_transaction& tx) {
            return service::common::stageEdgeSnapshot(c, tx, nodeId, c.userId, true);
        },
        [&](const std::string&) {
            common::outboxReady(c);
        }
    );
    if (!eventId) {
        co_return service::common::err(std::move(eventId.error()));
    }
    if (auto queued = co_await service::common::queueEdgeSnapshot(c, *eventId); !queued) {
        co_return service::common::err(std::move(queued.error()));
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> EdgeNodeService::reorderNodes(service::middleware::RequestContext& c, const ReorderNodesBody& body) {
    const auto auth = service::middleware::authPort(c);
    if (!auth) {
        co_return service::common::err(auth.error());
    }
    if (auto permitted = co_await (*auth)->requirePermission(c, c.userId, "iot:edge:edit"); !permitted) {
        co_return service::common::err(std::move(permitted.error()));
    }
    const auto& entries = body.get<"nodeIds">();
    if (entries.empty() || entries.size() > 1000) {
        co_return service::common::err(17003, "单次必须排序 1 - 1000 个节点", 400);
    }
    std::vector<std::string> ids;
    ids.reserve(entries.size());
    std::set<std::string_view> seen;
    for (const auto& entry : entries) {
        const auto id = ruvia::uuid::try_parse(entry.view());
        if (!id || !seen.emplace(ids.emplace_back(id->to_string())).second) {
            co_return service::common::err(17003, "节点排序列表包含无效或重复的节点 ID", 400);
        }
    }
    auto database = db(c);
    auto reordered = co_await service::infra::database::inTransaction(database, [&ids](ruvia::db_transaction& transaction) {
        return reorderSlots(transaction, ids);
    });
    if (!reordered) {
        co_return service::common::err(std::move(reordered.error()));
    }
    if (!reordered->empty()) {
        common::changed(c, message::live::topic::kEdge, message::live::joinIds(*reordered));
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> EdgeNodeService::setEnrollment(service::middleware::RequestContext& c, std::string_view id, const EnrollmentBody& body) {
    const auto& statusValue = body.get<"status">();
    if (statusValue.view().empty()) {
        co_return service::common::err(17003, "注册状态不能为空", 400);
    }
    const std::string status(statusValue.view());
    if (status != "approved") {
        co_return service::common::err(17003, "注册状态无效", 400);
    }
    const std::string name = body.get<"name">() ? std::string(body.get<"name">()->view()) : std::string{};
    try {
        auto result = co_await infra::database::commitAndNotify(infra::database::onRow<Node>(c, id), [&c, id, &status, &name](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<std::pair<std::string, std::string>>> {
            auto updateBuilder = transaction.repository<service::entities::EdgeNodeEntity>().update_builder();
            updateBuilder.set(service::entities::EdgeNodeEntity::column<"enrollment_status">().set(status)).set(service::entities::EdgeNodeEntity::column<"name">().set_null_if_empty(name)).set(service::entities::EdgeNodeEntity::column<"approved_by">().set(c.userId)).set(service::entities::EdgeNodeEntity::column<"approved_at">().set_now()).set(service::entities::EdgeNodeEntity::column<"updated_at">().set_now()).where(service::entities::EdgeNodeEntity::column<"id">() == id);
            updateBuilder.returning({ { "links", linkedIds(id) } });
            auto linkIds = co_await updateBuilder.get_scalar<std::string>();
            if (!linkIds) {
                co_return service::common::err(17001, "边缘节点不存在", 404);
            }
            co_await service::auth::ResourceAcl::grantCreatorManage(
                transaction,
                c.worker_state<service::common::UuidV7State>(),
                c.userId,
                "edge_node",
                id
            );
            auto event = co_await service::common::stageEdgeSnapshot(c, transaction, id, c.userId);
            if (!event) {
                co_return service::common::err(std::move(event.error()));
            }
            co_return std::pair{ std::move(*event), std::move(*linkIds) };
        },
                                                                [&](const auto& approved) {
                                                                    c.worker_state<common::ChangePort>().enrollment(id);
                                                                    common::outboxReady(c);
                                                                    common::changed(c, message::vpn::kHubReleaseTopic);
                                                                    common::changed(c, message::live::topic::kAuth);
                                                                    nodeChanged(c, id, approved.second);
                                                                });
        if (!result) {
            co_return service::common::err(std::move(result.error()));
        }
        try {
            // Approval must be useful without a second manual click. Queue the
            // current device snapshot immediately; the gateway will deliver it
            // as soon as the pending WebSocket becomes an enrolled session.
            if (const auto queued = co_await service::common::queueEdgeSnapshot(c, result->first); !queued) {
                LOG_WARN << "edge enrollment initial config sync skipped: node_id=" << id
                         << " error=" << queued.error().message;
            }
        } catch (const std::exception& error) {
            // A node may be approved before its first capability projection or
            // before it has any configurable devices. Approval itself must not
            // fail in those cases; capability changes and manual sync can retry.
            LOG_WARN << "edge enrollment initial config sync skipped: node_id=" << id
                     << " error=" << error.what();
        } catch (...) {
            LOG_WARN << "edge enrollment initial config sync skipped: node_id=" << id
                     << " error=unknown exception";
        }
    } catch (const std::exception& error) {
        LOG_WARN << "edge enrollment update failed: node_id=" << id
                 << " status=" << status << " error=" << error.what();
        throw;
    }
    co_return service::common::Result<void>{};
}

// Keep the pending predicate and deletion in one statement so concurrent
// approval cannot turn an enrollment rejection into removal of an active node.
ruvia::db_write_query_builder<service::entities::EdgeNodeEntity> pendingEnrollmentRemoval(
    ruvia::db_repository<service::entities::EdgeNodeEntity> nodes,
    std::string_view id
) {
    auto removal = nodes.delete_builder();
    removal.where(service::entities::EdgeNodeEntity::column<"id">() == id && service::entities::EdgeNodeEntity::column<"enrollment_status">() == "pending");
    return removal;
}

ruvia::task<service::common::Result<void>> EdgeNodeService::removeEnrollment(service::middleware::RequestContext& c, std::string_view id) {
    auto nodes = db(c).repository<Node>();
    const auto notify = [&] {
        // 删除节点会级联删除 edge_task；不依赖 Redis 清理结果。
        c.worker_state<common::ChangePort>().enrollment(id);
        FirmwareService::scheduleFirmwareCleanup(c, "remove-enrollment");
        common::changed(c, message::vpn::kHubReleaseTopic);
        common::changed(c, message::live::topic::kEdge, id);
    };
    bool removed = false;
    bool fkViolation = false;
    std::exception_ptr failure;
    try {
        removed = (co_await pendingEnrollmentRemoval(nodes, id).execute()).affected_rows() != 0;
    } catch (const ruvia::db_error& error) {
        if (error.kind() == ruvia::db_error_kind::foreign_key_violation) {
            fkViolation = true;
        } else {
            failure = std::current_exception();
        }
    }
    if (fkViolation) {
        co_return service::common::err(17008, "注册申请仍被采集链路引用，无法删除", 409);
    }
    if (failure) {
        if (infra::database::commitUncertain(failure) && co_await infra::database::awaitSettlement(infra::database::onRow<Node>(c, id))) {
            notify();
        }
        std::rethrow_exception(failure);
    }
    if (!removed) {
        auto existing = nodes.query_builder();
        existing.where(Node::column<"id">() == id);
        if (!co_await existing.get_exists()) {
            co_return service::common::err(17001, "边缘节点不存在", 404);
        }
        co_return service::common::err(17008, "只能删除待处理的注册申请", 409);
    }
    notify();
    (void)co_await redis(c).del(
        service::message::edge::sessionKey(id),
        service::message::edge::egressKey(id),
        service::message::edge::configKey(id),
        service::message::edge::configRevisionKey(id),
        service::message::edge::ioStateKey(id)
    );
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> EdgeNodeService::renameNode(service::middleware::RequestContext& c, std::string_view id, const NodeNameBody& body) {
    if (auto access = co_await EdgeAccessService::requireNodeAccess(c, id, "write"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const auto& nameValue = body.get<"name">();
    if (nameValue.view().empty()) {
        co_return service::common::err(17003, "节点名称不能为空", 400);
    }
    auto nodes = db(c).repository<Node>();
    auto update = nodes.update_builder();
    update.set(Node::column<"name">().set(nameValue.view()))
        .set(Node::column<"updated_at">().set_now())
        .where(Node::column<"id">() == id && Node::column<"name">().to_expr().is_distinct_from(nameValue.view()))
        .returning({ { "links", linkedIds(id) } });
    if (const auto links = co_await update.get_scalar<std::string>()) {
        nodeChanged(c, id, *links);
        co_return service::common::Result<void>{};
    }
    auto existing = nodes.query_builder();
    existing.where(Node::column<"id">() == id);
    if (!co_await existing.get_exists()) {
        co_return service::common::err(17001, "边缘节点不存在", 404);
    }
    co_return service::common::Result<void>{};
}

} // namespace service::edge_node
