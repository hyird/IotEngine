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
#include "service/entities/vpn.entity.h"
#include "service/infra/database/commit.h"
#include "service/modules/system/audit/audit.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/vpn/control.internal.h"
#include "service/modules/vpn/query.internal.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.error.h"
#include "service/utils/network.h"

namespace service::vpn {

ruvia::task<service::common::Result<ruvia::model_array<ruvia::json_value>>> VpnRouteService::list(
    service::middleware::RequestContext& c,
    std::optional<std::string_view> networkId,
    std::optional<std::string_view> edgeNodeId
) {
    auto queryBuilder = db(c).repository<service::entities::VpnRouteEntity>().query_builder("r");
    queryBuilder.select({ { "id", ruvia::pg_expr::jsonb_build_object({ jsonKey("id"), service::entities::VpnRouteEntity::column<"id">("r").to_expr(), jsonKey("networkId"), service::entities::VpnRouteEntity::column<"network_id">("r").to_expr(), jsonKey("edgePeerId"), service::entities::VpnRouteEntity::column<"edge_peer_id">("r").to_expr(), jsonKey("edgeNodeId"), service::entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr(), jsonKey("lanInterface"), service::entities::VpnRouteEntity::column<"lan_interface">("r").to_expr(), jsonKey("targetCidr"), service::entities::VpnRouteEntity::column<"target_cidr">("r").to_expr(), jsonKey("virtualCidr"), service::entities::VpnRouteEntity::column<"virtual_cidr">("r").to_expr(), jsonKey("mode"), service::entities::VpnRouteEntity::column<"mode">("r").to_expr(), jsonKey("natMode"), service::entities::VpnRouteEntity::column<"nat_mode">("r").to_expr(), jsonKey("status"), service::entities::VpnRouteEntity::column<"status">("r").to_expr(), jsonKey("enabled"), service::entities::VpnRouteEntity::column<"enabled">("r").to_expr(), jsonKey("lastError"), service::entities::VpnRouteEntity::column<"last_error">("r").to_expr(), jsonKey("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::VpnRouteEntity::column<"created_at">("r").to_expr() }), jsonKey("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::VpnRouteEntity::column<"updated_at">("r").to_expr() }) }) } }).join<service::entities::VpnPeerEntity>(ruvia::db_join_type::inner, "p", service::entities::VpnPeerEntity::column<"id">("p") == service::entities::VpnRouteEntity::column<"edge_peer_id">("r"));
    if (networkId && !networkId->empty()) {
        if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, *networkId, "VPN 网络 ID 无效"); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        queryBuilder.where(service::entities::VpnRouteEntity::column<"network_id">("r").to_expr() == ruvia::db_expr::value(*networkId).cast(ruvia::db_data_type::uuid));
    }
    if (edgeNodeId && !edgeNodeId->empty()) {
        if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, *edgeNodeId, "Edge 节点 ID 无效"); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        queryBuilder.and_where(service::entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr() == ruvia::db_expr::value(*edgeNodeId).cast(ruvia::db_data_type::uuid));
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    if (!actor->superadmin) {
        queryBuilder.and_where(vpnReadScope(*actor, service::entities::VpnRouteEntity::column<"network_id">("r").to_expr(), service::entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr()));
    }
    queryBuilder.order_by(service::entities::VpnRouteEntity::column<"created_at">("r").desc()).limit(1000);
    co_return jsonObjectList(co_await queryBuilder.get_scalars<std::string>());
}

ruvia::task<service::common::Result<void>> VpnRouteService::update(
    service::middleware::RequestContext& c,
    std::string_view id,
    const VpnRoutePatchBody& payload
) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "VPN 路由 ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    {
        auto preBuilder = db(c).repository<service::entities::VpnRouteEntity>().query_builder();
        preBuilder.select({ { "network_id", ruvia::db_expr::column(service::entities::VpnRouteEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) } })
            .where(ruvia::db_expr::column(service::entities::VpnRouteEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        const auto networkId = co_await preBuilder.get_scalar<std::string>();
        if (!networkId) {
            co_return service::common::err(kNotFoundErrorCode, "VPN 路由不存在", 404);
        }
        if (auto access = co_await requireNetworkAccess(c, *networkId, "write"); !access) {
            co_return service::common::err(std::move(access.error()));
        }
    }
    std::string networkId;
    const auto change = [id, &payload, &c, &networkId](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<void>> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
        auto currentBuilder = transaction.repository<service::entities::VpnRouteEntity>().query_builder();
        currentBuilder.select({ service::entities::VpnRouteEntity::column<"edge_peer_id">().select(), service::entities::VpnRouteEntity::column<"lan_interface">().select(), service::entities::VpnRouteEntity::column<"target_cidr">().select(), service::entities::VpnRouteEntity::column<"virtual_cidr">().select(), service::entities::VpnRouteEntity::column<"mode">().select(), service::entities::VpnRouteEntity::column<"enabled">().select() }).where(ruvia::db_expr::column(service::entities::VpnRouteEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        currentBuilder.add_select({ service::entities::VpnRouteEntity::column<"network_id">().select() });
        auto current = co_await currentBuilder.get_first();
        if (!current) {
            co_return service::common::err(kNotFoundErrorCode, "VPN 路由不存在", 404);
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
            co_return service::common::err(kStateConflictErrorCode, "VPN 映射中只有虚拟网段可以修改", 409);
        }
        const auto requestedVirtual = optionalVpnText(payload.get<"virtualCidr">());
        const std::string_view virtualText = requestedVirtual ? std::string_view(*requestedVirtual) : std::string_view(currentVirtual);
        const auto target = service::utils::network::parseCidr(currentTarget, 1, 30);
        const auto virtualNetwork = service::utils::network::parseCidr(virtualText, 1, 30);
        if (!target || !virtualNetwork || target->prefix != virtualNetwork->prefix ||
            !service::utils::network::isPrivateIpv4(*target) || !service::message::vpn::kVirtualLanPool.contains(virtualNetwork->network) ||
            !service::message::vpn::kVirtualLanPool.contains(virtualNetwork->network + virtualNetwork->size() - 1U) ||
            virtualNetwork->overlaps(*target)) {
            co_return service::common::err(kInvalidRequestErrorCode, "VPN 路由 CIDR 无效或不是等长私网映射", 400);
        }
        if (currentMode != "nat" || !currentEnabled) {
            co_return service::common::err(kStateConflictErrorCode, "VPN 自动映射只能保持启用的 NAT 模式", 409);
        }
        const auto virtualCidr = virtualNetwork->text();
        if (virtualCidr == currentVirtual) {
            co_return service::common::Result<void>{};
        }
        auto conflictsQueryBuilder = transaction.repository<service::entities::VpnRouteEntity>().query_builder();
        conflictsQueryBuilder.select({ service::entities::VpnRouteEntity::column<"target_cidr">().select(), service::entities::VpnRouteEntity::column<"virtual_cidr">().select() }).where(ruvia::db_expr::column(service::entities::VpnRouteEntity::column_name<"id">()) != ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        const auto conflicts = co_await conflictsQueryBuilder.get_many();
        for (const auto& row : conflicts) {
            const auto otherTarget = service::utils::network::parseCidr(row.get<"target_cidr">(), 1, 30);
            const auto otherVirtual = service::utils::network::parseCidr(row.get<"virtual_cidr">(), 1, 30);
            if ((otherTarget && virtualNetwork->overlaps(*otherTarget)) ||
                (otherVirtual && virtualNetwork->overlaps(*otherVirtual))) {
                co_return service::common::err(kAddressConflictErrorCode, "虚拟网段与全局已有网段重叠", 409);
            }
        }
        // Take the peer before its route, in the same order as receipt projection.
        // Fence ACKs for the old mapping now, not after an audit or Hub RPC.
        // A reserved revision has no task yet, even if demand is unchanged.
        using Peer = service::entities::VpnPeerEntity;
        auto reserve = transaction.repository<Peer>().update_builder();
        reserve.set(Peer::column<"config_revision">().increment(1))
            .set(Peer::column<"config_pending_by">().set(c.userId))
            .set(Peer::column<"updated_at">().set_now())
            .where(Peer::column<"id">() == current->get<"edge_peer_id">())
            .and_where(Peer::column<"status">() != "revoked");
        if (!(co_await reserve.execute()).affected_rows()) {
            co_return service::common::err(kStateConflictErrorCode, "VPN Peer 已撤销", 409);
        }
        auto updateBuilder = transaction.repository<service::entities::VpnRouteEntity>().update_builder();
        updateBuilder.set(service::entities::VpnRouteEntity::column<"virtual_cidr">().set(virtualCidr)).set(service::entities::VpnRouteEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::entities::VpnRouteEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        if (!(co_await updateBuilder.execute()).affected_rows()) {
            co_return service::common::err(kNotFoundErrorCode, "VPN 路由不存在", 404);
        }
        networkId = std::move(*current).take<"network_id">();
        co_return service::common::Result<void>{};
    };
    if (auto updated = co_await infra::database::commitOrRecover(infra::database::onRow<service::entities::VpnRouteEntity>(c, id), change, [&] {
            if (!networkId.empty()) {
                common::changed(c, message::vpn::kHubReleaseTopic);
                common::changed(c, message::live::topic::kVpn, networkId);
            }
        });
        !updated) {
        co_return service::common::err(std::move(updated.error()));
    }
    if (!networkId.empty()) {
        common::changed(c, message::live::topic::kVpn, networkId);
        if (auto reconciled = co_await reconcileHub(c); !reconciled) {
            co_return service::common::err(std::move(reconciled.error()));
        }
    }
    co_await service::audit::recordSuccess(db(c), c.worker_state<service::common::UuidV7State>(), c.userId, "vpn.route.update", "vpn_route", id);
    co_return service::common::Result<void>{};
}

} // namespace service::vpn
