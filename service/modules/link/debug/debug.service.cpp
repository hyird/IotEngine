#include "service/modules/link/debug/debug.service.h"

#include <string>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/packet_log/packet_log.message.h"
#include "service/infra/database/commit.h"
#include "service/modules/debug/debug.service.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.error.h"
#include "service/modules/link/link.internal.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/link/query/query.service.h"

namespace service::link {

namespace {

namespace sql = service::common::database;

template <typename Context>
ruvia::task<bool> edgeDebugNodeAvailable(Context& database, std::string_view nodeId) {
    if (!ruvia::uuid::try_parse(nodeId)) {
        co_return false;
    }
    using Node = service::edge_node::entities::EdgeNodeEntity;
    auto query = database.template repository<Node>().query_builder();
    query.where(Node::column<"id">() == nodeId && Node::column<"enrollment_status">() == "approved")
        .and_where(ruvia::pg_column<Node, "capability">().json_text_equals("deviceConfig", "true"));
    co_return co_await query.get_exists();
}

ruvia::task<void> requireEdgeDebugNode(service::middleware::RequestContext& c, std::string_view nodeId) {
    auto database = db(c);
    if (!co_await edgeDebugNodeAvailable(database, nodeId)) {
        service::common::fail(kStateConflictErrorCode, "节点未批准或不支持链路调试配置", 409);
    }
}

ruvia::task<LinkItemDto> requireDebugAccess(service::middleware::RequestContext& c, std::string_view id) {
    auto link = co_await LinkQueryService::detail(c, id);
    const auto ownerId = link.get<"created_by">() ? link.get<"created_by">()->view() : std::string_view{};
    const auto edgeNodeId = link.get<"edge_node_id">() ? link.get<"edge_node_id">()->view() : std::string_view{};
    co_await requireLinkAccess(c, c.userId, id, ownerId, "control", edgeNodeId);
    co_return link;
}

} // namespace

ruvia::task<ruvia::model_boxed_array<service::debug::DebugAcquisitionDto>> LinkDebugService::packets(service::middleware::RequestContext& c, std::string_view id) {
    (void)co_await requireDebugAccess(c, id);
    co_await service::debug::extendLease(redis(c), message::packet_log::leaseKey("link", id));
    co_return co_await service::debug::packets(redis(c), service::message::packet_log::linkIndexKey(id));
}

ruvia::task<void> LinkDebugService::setEnabled(service::middleware::RequestContext& c, std::string_view id, bool enabled) {
    const auto link = co_await requireDebugAccess(c, id);
    const auto edgeNodeId = link.get<"edge_node_id">() ? link.get<"edge_node_id">()->view() : std::string_view{};
    if (link.get<"execution">() && link.get<"execution">()->view() == "edge" && enabled) {
        co_await requireEdgeDebugNode(c, edgeNodeId);
    }
    const auto write = co_await infra::database::commitAndNotify(db(c), [&c, id, enabled, edgeNodeId](ruvia::db_transaction& transaction) -> ruvia::task<debug::DebugWrite> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto currentBuilder = transaction.repository<entities::LinkEntity>().query_builder();
        currentBuilder.select({ entities::LinkEntity::column<"debug_enabled">().select() }).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"deleted_at">().is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
        const auto current = co_await currentBuilder.get_scalar<bool>();
        if (!current) {
            service::common::fail(kNotFoundErrorCode, "链路不存在", 404);
        }
        const bool changed = *current != enabled;
        if (changed || enabled) {
            auto queryBuilder = transaction.repository<entities::LinkEntity>().update_builder();
            queryBuilder.set(entities::LinkEntity::column<"debug_enabled">().set(enabled)).where(sql::activeId<entities::LinkEntity>(id));
            if (changed) {
                queryBuilder.set(entities::LinkEntity::column<"updated_at">().set_now());
            }
            (void)co_await queryBuilder.execute();
        }
        debug::DebugWrite result{ changed, {} };
        if (changed && !edgeNodeId.empty() && (enabled || co_await edgeDebugNodeAvailable(transaction, edgeNodeId))) {
            result.snapshot = co_await common::stageEdgeSnapshot(c, transaction, edgeNodeId, c.userId);
        }
        co_return result;
    },
                                                                 [&](const debug::DebugWrite& pending) {
                                                                     pending.publish(c, message::live::topic::kLink, id, enabled);
                                                                 });
    co_await service::debug::setLease(redis(c), message::packet_log::leaseKey("link", id), enabled);
    if (!write.snapshot.empty()) {
        try {
            (void)co_await common::queueEdgeSnapshot(c, write.snapshot);
        } catch (...) {
            service::common::fail(kDispatchFailedErrorCode, "调试设置已保存，下发未成功，请从边缘节点同步配置重试", 502);
        }
    }
}

ruvia::task<void> LinkDebugService::extendLease(ruvia::context& c, std::string_view id) {
    return service::debug::extendLease(ruvia::redis(c), message::packet_log::leaseKey("link", id));
}

} // namespace service::link
