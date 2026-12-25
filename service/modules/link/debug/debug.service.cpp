#include "service/modules/link/debug/debug.service.h"

#include <string>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/packet_log/packet_log.message.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/infra/database/commit.h"
#include "service/modules/debug/debug.service.h"
#include "service/modules/link/link.error.h"
#include "service/modules/link/link.internal.h"
#include "service/modules/link/query/query.service.h"

namespace service::link {

namespace {

namespace sql = service::common::database;

template <typename Context>
ruvia::task<bool> edgeDebugNodeAvailable(Context& database, std::string_view nodeId) {
    if (!ruvia::uuid::try_parse(nodeId)) {
        co_return false;
    }
    using Node = service::entities::EdgeNodeEntity;
    auto query = database.template repository<Node>().query_builder();
    query.where(Node::column<"id">() == nodeId && Node::column<"enrollment_status">() == "approved")
        .and_where(ruvia::pg_column<Node, "capability">().json_text_equals("deviceConfig", "true"));
    co_return co_await query.get_exists();
}

ruvia::task<service::common::Result<void>> requireEdgeDebugNode(service::middleware::RequestContext& c, std::string_view nodeId) {
    auto database = db(c);
    if (!co_await edgeDebugNodeAvailable(database, nodeId)) {
        co_return service::common::err(kStateConflictErrorCode, "节点未批准或不支持链路调试配置", 409);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<LinkItemDto>> requireDebugAccess(service::middleware::RequestContext& c, std::string_view id) {
    auto link = co_await LinkQueryService::detail(c, id);
    if (!link) {
        co_return service::common::err(std::move(link.error()));
    }
    const auto ownerId = link->get<"created_by">() ? link->get<"created_by">()->view() : std::string_view{};
    const auto edgeNodeId = link->get<"edge_node_id">() ? link->get<"edge_node_id">()->view() : std::string_view{};
    if (auto access = co_await requireLinkAccess(c, c.userId, id, ownerId, "control", edgeNodeId); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    co_return std::move(*link);
}

} // namespace

ruvia::task<service::common::Result<ruvia::model_boxed_array<service::debug::DebugAcquisitionDto>>> LinkDebugService::packets(service::middleware::RequestContext& c, std::string_view id) {
    if (auto access = co_await requireDebugAccess(c, id); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    co_return co_await service::debug::packets(redis(c), service::message::packet_log::linkIndexKey(id));
}

ruvia::task<service::common::Result<void>> LinkDebugService::setEnabled(service::middleware::RequestContext& c, std::string_view id, bool enabled) {
    const auto link = co_await requireDebugAccess(c, id);
    if (!link) {
        co_return service::common::err(link.error());
    }
    const auto edgeNodeId = link->get<"edge_node_id">() ? link->get<"edge_node_id">()->view() : std::string_view{};
    if (link->get<"execution">() && link->get<"execution">()->view() == "edge" && enabled) {
        if (auto available = co_await requireEdgeDebugNode(c, edgeNodeId); !available) {
            co_return service::common::err(std::move(available.error()));
        }
    }
    const auto write = co_await infra::database::commitAndNotify(
        infra::database::onRow<service::entities::LinkEntity>(c, id),
        [&c, id, enabled, edgeNodeId](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<debug::DebugWrite>> {
            auto currentBuilder = transaction.repository<service::entities::LinkEntity>().query_builder();
            currentBuilder.select({ service::entities::LinkEntity::column<"debug_enabled">().select() }).where(service::entities::LinkEntity::column<"id">() == id && service::entities::LinkEntity::column<"deleted_at">().is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
            const auto current = co_await currentBuilder.get_scalar<bool>();
            if (!current) {
                co_return service::common::err(kNotFoundErrorCode, "链路不存在", 404);
            }
            const bool changed = *current != enabled;
            if (changed || enabled) {
                auto queryBuilder = transaction.repository<service::entities::LinkEntity>().update_builder();
                queryBuilder.set(service::entities::LinkEntity::column<"debug_enabled">().set(enabled)).where(sql::activeId<service::entities::LinkEntity>(id));
                if (changed) {
                    queryBuilder.set(service::entities::LinkEntity::column<"updated_at">().set_now());
                }
                (void)co_await queryBuilder.execute();
            }
            debug::DebugWrite result{ changed, {} };
            if (changed && !edgeNodeId.empty() && (enabled || co_await edgeDebugNodeAvailable(transaction, edgeNodeId))) {
                auto snapshot = co_await common::stageEdgeSnapshot(c, transaction, edgeNodeId, c.userId);
                if (!snapshot) {
                    co_return service::common::err(std::move(snapshot.error()));
                }
                result.snapshot = std::move(*snapshot);
            }
            co_return result;
        },
        [&](const debug::DebugWrite& pending) {
            pending.publish(c, message::live::topic::kLink, id, enabled);
        }
    );
    if (!write) {
        co_return service::common::err(write.error());
    }
    co_await service::debug::setLease(redis(c), message::packet_log::leaseKey("link", id), enabled);
    if (!write->snapshot.empty()) {
        bool dispatchFailed = false;
        try {
            if (auto queued = co_await common::queueEdgeSnapshot(c, write->snapshot); !queued) {
                dispatchFailed = true;
            }
        } catch (...) {
            dispatchFailed = true;
        }
        if (dispatchFailed) {
            co_return service::common::err(kDispatchFailedErrorCode, "调试设置已保存，下发未成功，请从边缘节点同步配置重试", 502);
        }
    }
    co_return service::common::Result<void>{};
}

ruvia::task<void> LinkDebugService::extendLease(ruvia::redis_executor redis, std::string_view id) {
    return service::debug::extendLease(std::move(redis), message::packet_log::leaseKey("link", id));
}

} // namespace service::link
