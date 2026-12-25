#include "service/modules/vpn/route/route.service.h"

#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/infra/database/commit.h"
#include "service/modules/system/audit/audit.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/vpn/control.internal.h"
#include "service/modules/vpn/query.internal.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.error.h"
#include "service/utils/network.h"

namespace service::vpn {

ruvia::task<ruvia::model_array<ruvia::json_value>> VpnRouteService::list(
    service::middleware::RequestContext& c,
    std::optional<std::string_view> networkId,
    std::optional<std::string_view> edgeNodeId
) {
    auto queryBuilder = db(c).repository<entities::VpnRouteEntity>().query_builder("r");
    queryBuilder.select({ { "id", ruvia::pg_expr::jsonb_build_object({ jsonKey("id"), entities::VpnRouteEntity::column<"id">("r").to_expr(), jsonKey("networkId"), entities::VpnRouteEntity::column<"network_id">("r").to_expr(), jsonKey("edgePeerId"), entities::VpnRouteEntity::column<"edge_peer_id">("r").to_expr(), jsonKey("edgeNodeId"), entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr(), jsonKey("lanInterface"), entities::VpnRouteEntity::column<"lan_interface">("r").to_expr(), jsonKey("targetCidr"), entities::VpnRouteEntity::column<"target_cidr">("r").to_expr(), jsonKey("virtualCidr"), entities::VpnRouteEntity::column<"virtual_cidr">("r").to_expr(), jsonKey("mode"), entities::VpnRouteEntity::column<"mode">("r").to_expr(), jsonKey("natMode"), entities::VpnRouteEntity::column<"nat_mode">("r").to_expr(), jsonKey("status"), entities::VpnRouteEntity::column<"status">("r").to_expr(), jsonKey("enabled"), entities::VpnRouteEntity::column<"enabled">("r").to_expr(), jsonKey("lastError"), entities::VpnRouteEntity::column<"last_error">("r").to_expr(), jsonKey("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::VpnRouteEntity::column<"created_at">("r").to_expr() }), jsonKey("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::VpnRouteEntity::column<"updated_at">("r").to_expr() }) }) } }).join<entities::VpnPeerEntity>(ruvia::db_join_type::inner, "p", entities::VpnPeerEntity::column<"id">("p") == entities::VpnRouteEntity::column<"edge_peer_id">("r"));
    if (networkId && !networkId->empty()) {
        service::common::requireUuid(kInvalidRequestErrorCode, *networkId, "VPN 网络 ID 无效");
        queryBuilder.where(entities::VpnRouteEntity::column<"network_id">("r").to_expr() == ruvia::db_expr::value(*networkId).cast(ruvia::db_data_type::uuid));
    }
    if (edgeNodeId && !edgeNodeId->empty()) {
        service::common::requireUuid(kInvalidRequestErrorCode, *edgeNodeId, "Edge 节点 ID 无效");
        queryBuilder.and_where(entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr() == ruvia::db_expr::value(*edgeNodeId).cast(ruvia::db_data_type::uuid));
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor.superadmin) {
        queryBuilder.and_where(vpnReadScope(actor, entities::VpnRouteEntity::column<"network_id">("r").to_expr(), entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr()));
    }
    queryBuilder.order_by(entities::VpnRouteEntity::column<"created_at">("r").desc()).limit(1000);
    co_return jsonObjectList(co_await queryBuilder.get_scalars<std::string>());
}

ruvia::task<void> VpnRouteService::update(
    service::middleware::RequestContext& c,
    std::string_view id,
    const VpnRoutePatchBody& payload
) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "VPN 路由 ID 无效");
    {
        auto preBuilder = db(c).repository<entities::VpnRouteEntity>().query_builder();
        preBuilder.select({ { "network_id", ruvia::db_expr::column(entities::VpnRouteEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) } })
            .where(ruvia::db_expr::column(entities::VpnRouteEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        const auto networkId = co_await preBuilder.get_scalar<std::string>();
        if (!networkId) {
            service::common::fail(kNotFoundErrorCode, "VPN 路由不存在", 404);
        }
        co_await requireNetworkAccess(c, *networkId, "write");
    }
    std::string networkId;
    const auto change = [id, &payload, &c, &networkId](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
        auto currentBuilder = transaction.repository<entities::VpnRouteEntity>().query_builder();
        currentBuilder.select({ entities::VpnRouteEntity::column<"edge_peer_id">().select(), entities::VpnRouteEntity::column<"lan_interface">().select(), entities::VpnRouteEntity::column<"target_cidr">().select(), entities::VpnRouteEntity::column<"virtual_cidr">().select(), entities::VpnRouteEntity::column<"mode">().select(), entities::VpnRouteEntity::column<"enabled">().select() }).where(ruvia::db_expr::column(entities::VpnRouteEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        currentBuilder.add_select({ entities::VpnRouteEntity::column<"network_id">().select() });
        auto current = co_await currentBuilder.get_first();
        if (!current) {
            service::common::fail(kNotFoundErrorCode, "VPN 路由不存在", 404);
        }
        const auto& currentInterface = current->get<"lan_interface">();
        const auto& currentTarget = current->get<"target_cidr">();
        const auto& currentVirtual = current->get<"virtual_cidr">();
        const auto& currentMode = current->get<"mode">();
        const bool currentEnabled = current->get<"enabled">();
        const auto requestedTarget = optionalVpnText(payload.get<"targetCidr">());
        const auto requestedInterface = optionalVpnText(payload.get<"lanInterface">());
        const auto requestedMode = optionalVpnText(payload.get<"mode">());
        const auto& requestedEnabled = payload.get<"enabled">();
        if ((requestedTarget && *requestedTarget != currentTarget) ||
            (requestedInterface && *requestedInterface != currentInterface) ||
            (requestedMode && *requestedMode != currentMode) ||
            (requestedEnabled && *requestedEnabled != currentEnabled)) {
            service::common::fail(kStateConflictErrorCode, "VPN 映射中只有虚拟网段可以修改", 409);
        }
        const auto requestedVirtual = optionalVpnText(payload.get<"virtualCidr">());
        const std::string_view virtualText = requestedVirtual ? std::string_view(*requestedVirtual) : std::string_view(currentVirtual);
        const auto target = service::utils::network::parseCidr(currentTarget, 1, 30);
        const auto virtualNetwork = service::utils::network::parseCidr(virtualText, 1, 30);
        if (!target || !virtualNetwork || target->prefix != virtualNetwork->prefix ||
            !service::utils::network::isPrivateIpv4(*target) || !service::message::vpn::kVirtualLanPool.contains(virtualNetwork->network) ||
            !service::message::vpn::kVirtualLanPool.contains(virtualNetwork->network + virtualNetwork->size() - 1U) ||
            virtualNetwork->overlaps(*target)) {
            service::common::fail(kInvalidRequestErrorCode, "VPN 路由 CIDR 无效或不是等长私网映射", 400);
        }
        if (currentMode != "nat" || !currentEnabled) {
            service::common::fail(kStateConflictErrorCode, "VPN 自动映射只能保持启用的 NAT 模式", 409);
        }
        const auto virtualCidr = virtualNetwork->text();
        if (virtualCidr == currentVirtual) {
            co_return;
        }
        auto conflictsQueryBuilder = transaction.repository<entities::VpnRouteEntity>().query_builder();
        conflictsQueryBuilder.select({ entities::VpnRouteEntity::column<"target_cidr">().select(), entities::VpnRouteEntity::column<"virtual_cidr">().select() }).where(ruvia::db_expr::column(entities::VpnRouteEntity::column_name<"id">()) != ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        const auto conflicts = co_await conflictsQueryBuilder.get_many();
        for (const auto& row : conflicts) {
            const auto otherTarget = service::utils::network::parseCidr(row.get<"target_cidr">(), 1, 30);
            const auto otherVirtual = service::utils::network::parseCidr(row.get<"virtual_cidr">(), 1, 30);
            if ((otherTarget && virtualNetwork->overlaps(*otherTarget)) ||
                (otherVirtual && virtualNetwork->overlaps(*otherVirtual))) {
                service::common::fail(kAddressConflictErrorCode, "虚拟网段与全局已有网段重叠", 409);
            }
        }
        // Take the peer before its route, in the same order as receipt projection.
        // Fence ACKs for the old mapping now, not after an audit or Hub RPC.
        // A reserved revision has no task yet, even if demand is unchanged.
        using Peer = entities::VpnPeerEntity;
        auto reserve = transaction.repository<Peer>().update_builder();
        reserve.set(Peer::column<"config_revision">().increment(1))
            .set(Peer::column<"config_pending_by">().set(c.userId))
            .set(Peer::column<"updated_at">().set_now())
            .where(Peer::column<"id">() == current->get<"edge_peer_id">())
            .and_where(Peer::column<"status">() != "revoked");
        if (!(co_await reserve.execute()).affected_rows()) {
            service::common::fail(kStateConflictErrorCode, "VPN Peer 已撤销", 409);
        }
        auto updateBuilder = transaction.repository<entities::VpnRouteEntity>().update_builder();
        updateBuilder.set(entities::VpnRouteEntity::column<"virtual_cidr">().set(virtualCidr)).set(entities::VpnRouteEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::VpnRouteEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        if (!(co_await updateBuilder.execute()).affected_rows()) {
            service::common::fail(kNotFoundErrorCode, "VPN 路由不存在", 404);
        }
        networkId = std::move(*current).take<"network_id">();
    };
    co_await infra::database::commitOrRecover(infra::database::onRow<entities::VpnRouteEntity>(c, id), change, [&] {
        if (!networkId.empty()) {
            common::changed(c, message::vpn::kHubReleaseTopic);
            common::changed(c, message::live::topic::kVpn, networkId);
        }
    });
    if (!networkId.empty()) {
        common::changed(c, message::live::topic::kVpn, networkId);
        co_await reconcileHub(c);
    }
    co_await service::audit::recordSuccess(db(c), c.worker_state<service::common::UuidV7State>(), c.userId, "vpn.route.update", "vpn_route", id);
}

} // namespace service::vpn
