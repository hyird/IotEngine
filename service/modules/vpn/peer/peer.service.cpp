#include "service/modules/vpn/peer/peer.service.h"

#include <array>
#include <cstdint>
#include <exception>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/vpn.port.h"
#include "service/common/vpn/wireguard.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/system/audit/audit.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/vpn/control.internal.h"
#include "service/modules/vpn/network/network.internal.h"
#include "service/modules/vpn/query.internal.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.error.h"
#include "service/utils/json.h"
#include "service/utils/network.h"

namespace service::vpn {

namespace {
std::string jsonArray(const std::vector<std::string>& values) {
    std::string result{ "[" };
    for (std::size_t index = 0; index < values.size(); ++index) {
        if (index != 0) {
            result.push_back(',');
        }
        result += service::utils::jsonQuoted(values[index]);
    }
    result.push_back(']');
    return result;
}

ruvia::task<void> validateAllowedRoutes(
    service::middleware::RequestContext& c,
    std::string_view networkId,
    const std::vector<std::string>& routes
) {
    if (routes.empty()) {
        co_return;
    }
    for (const auto& route : routes) {
        if (!service::utils::network::parseCidr(route, 1, 30)) {
            service::common::fail(kInvalidRequestErrorCode, "Peer 授权路由 CIDR 无效", 400);
        }
    }
    auto queryBuilder = db(c).repository<entities::VpnRouteEntity>().query_builder();
    queryBuilder.select({ entities::VpnRouteEntity::column<"virtual_cidr">().select() })
        .where(entities::VpnRouteEntity::column<"network_id">() == networkId)
        .and_where(entities::VpnRouteEntity::column<"enabled">().is_true())
        .and_where(entities::VpnRouteEntity::column<"status">() == "active");
    auto permittedRoutes = co_await queryBuilder.get_scalars<std::string>();
    std::unordered_set<std::string> allowed;
    allowed.reserve(permittedRoutes.size());
    for (auto& route : permittedRoutes) {
        allowed.emplace(std::move(route));
    }
    for (const auto& route : routes) {
        if (!allowed.contains(route)) {
            service::common::fail(kPermissionDeniedErrorCode, "Peer 授权路由不属于该 VPN 网络", 403);
        }
    }
}

ruvia::task<void> syncEdgeRoutes(service::middleware::RequestContext& c, std::string_view peerId, std::string_view networkId, std::string_view edgeNodeId, std::int64_t reservationRevision = 0) {
    service::message::vpn::EdgeRouteSync request;
    request.set<"peerId">(peerId).set<"networkId">(networkId).set<"edgeNodeId">(edgeNodeId).set<"actorId">(std::string_view(c.userId)).set<"reservationRevision">(reservationRevision);
    co_await service::common::requirePort<service::common::VpnControlPort>(c, "VPN control port is not registered")
        .syncEdgeRoutes(service::common::connectionContext(c), request);
}

ruvia::task<void> discardEdgePeer(service::middleware::RequestContext& c, std::string_view id, std::int64_t revision) {
    co_await db(c, "coordination").in_transaction([id, revision](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
        auto removalBuilder = transaction.repository<entities::VpnPeerEntity>().delete_builder();
        removalBuilder.where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"peer_type">()) == "edge").and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"status">()) == "revoked");
        removalBuilder.and_where(entities::VpnPeerEntity::column<"release_id">().is_null())
            .and_where(entities::VpnPeerEntity::column<"revoked_at">().is_null())
            .and_where(entities::VpnPeerEntity::column<"config_revision">() == revision);
        (void)co_await removalBuilder.execute();
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}
} // namespace

ruvia::task<std::string> VpnPeerService::list(
    service::middleware::RequestContext& c,
    std::optional<std::string_view> networkId,
    std::optional<std::string_view> edgeNodeId
) {
    auto queryBuilder = db(c).repository<entities::VpnPeerEntity>().query_builder("p");
    queryBuilder.select({ { "id", ruvia::pg_expr::jsonb_build_object({ jsonKey("id"), entities::VpnPeerEntity::column<"id">("p").to_expr(), jsonKey("networkId"), entities::VpnPeerEntity::column<"network_id">("p").to_expr(), jsonKey("peerType"), entities::VpnPeerEntity::column<"peer_type">("p").to_expr(), jsonKey("edgeNodeId"), entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr(), jsonKey("userId"), entities::VpnPeerEntity::column<"user_id">("p").to_expr(), jsonKey("name"), entities::VpnPeerEntity::column<"name">("p").to_expr(), jsonKey("publicKey"), entities::VpnPeerEntity::column<"public_key">("p").to_expr(), jsonKey("assignedIpv4"), ruvia::db_expr::call("host", { entities::VpnPeerEntity::column<"assigned_ipv4">("p").to_expr() }), jsonKey("allowedRoutes"), entities::VpnPeerEntity::column<"allowed_routes">("p").to_expr(), jsonKey("status"), entities::VpnPeerEntity::column<"status">("p").to_expr(), jsonKey("configRevision"), entities::VpnPeerEntity::column<"config_revision">("p").to_expr(), jsonKey("lastHandshakeAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::VpnPeerEntity::column<"last_handshake_at">("p").to_expr() }), jsonKey("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { entities::VpnPeerEntity::column<"created_at">("p").to_expr() }) }) } });
    if (networkId && !networkId->empty()) {
        service::common::requireUuid(kInvalidRequestErrorCode, *networkId, "VPN 网络 ID 无效");
        queryBuilder.where(entities::VpnPeerEntity::column<"network_id">("p").to_expr() == ruvia::db_expr::value(*networkId).cast(ruvia::db_data_type::uuid));
    }
    if (edgeNodeId && !edgeNodeId->empty()) {
        service::common::requireUuid(kInvalidRequestErrorCode, *edgeNodeId, "Edge 节点 ID 无效");
        queryBuilder.and_where(entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr() == ruvia::db_expr::value(*edgeNodeId).cast(ruvia::db_data_type::uuid));
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor.superadmin) {
        queryBuilder.and_where(vpnReadScope(actor, entities::VpnPeerEntity::column<"network_id">("p").to_expr(), entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr()));
    }
    queryBuilder.order_by(entities::VpnPeerEntity::column<"created_at">("p").desc()).limit(1000);
    co_return jsonObjectList(co_await queryBuilder.get_scalars<std::string>());
}

ruvia::task<std::string> VpnPeerService::create(service::middleware::RequestContext& c, const VpnPeerBody& payload) {
    const auto networkId = co_await ensureDefaultNetwork(c);
    const auto requestedNetworkId = optionalVpnText(payload.get<"networkId">());
    if (requestedNetworkId && !ruvia::uuid::try_parse(*requestedNetworkId)) {
        service::common::fail(kInvalidRequestErrorCode, "VPN 网络 ID 无效", 400);
    }
    if (requestedNetworkId && *requestedNetworkId != networkId) {
        service::common::fail(kStateConflictErrorCode, "VPN 仅使用默认 iot-server 网络", 409);
    }
    co_await requireNetworkAccess(c, networkId, "write");
    const std::string peerType(payload.get<"peerType">().view());
    if (peerType != "windows" && peerType != "edge") {
        service::common::fail(kInvalidRequestErrorCode, "Peer 类型只支持 windows 或 edge", 400);
    }
    const std::string name(payload.get<"name">().view());
    auto publicKey = optionalVpnText(payload.get<"publicKey">()).value_or("");
    if (!publicKey.empty() && !service::common::wireguard::validManagedKey(publicKey)) {
        service::common::fail(kInvalidRequestErrorCode, "WireGuard 公钥格式无效", 400);
    }
    std::string edgeNodeId;
    std::string userId = c.userId;
    if (peerType == "edge") {
        edgeNodeId = optionalVpnText(payload.get<"edgeNodeId">()).value_or("");
        if (!ruvia::uuid::try_parse(edgeNodeId)) {
            service::common::fail(kInvalidRequestErrorCode, "Edge 节点 ID 无效", 400);
        }
    } else if (publicKey.empty()) {
        service::common::fail(kInvalidRequestErrorCode, "Windows Peer 必须提供公钥", 400);
    }
    auto networkQueryBuilder = db(c).repository<entities::VpnNetworkEntity>().query_builder();
    networkQueryBuilder.select({ entities::VpnNetworkEntity::column<"overlay_cidr">().select(), entities::VpnNetworkEntity::column<"status">().select() }).where(ruvia::db_expr::column(entities::VpnNetworkEntity::column_name<"id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null());
    const auto network = co_await networkQueryBuilder.get_first();
    if (!network) {
        service::common::fail(kNotFoundErrorCode, "VPN 网络不存在", 404);
    }
    if (network->get<"status">() != "enabled") {
        service::common::fail(kStateConflictErrorCode, "VPN 网络已停用", 409);
    }
    if (peerType == "edge") {
        const auto vpnCapability = ruvia::pg_expr::json_path_text(service::edge_node::entities::EdgeNodeEntity::column<"capability">().to_expr(), { "vpn", "publicKey" });
        auto edgeQueryBuilder = db(c).repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
        edgeQueryBuilder.select({ { "public_key", ruvia::db_expr::coalesce({ vpnCapability, ruvia::db_expr::value("") }) }, { "approved_by", ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"approved_by">()).cast(ruvia::db_data_type::text) } }).where(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(edgeNodeId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"enrollment_status">()) == "approved");
        auto edgeNode = co_await edgeQueryBuilder.get_first<entities::EdgeVpnRegistration>();
        if (!edgeNode) {
            service::common::fail(kNotFoundErrorCode, "Edge 节点不存在或尚未批准", 404);
        }
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (!actor.superadmin && (edgeNode->is_null<"approved_by">() || edgeNode->get<"approved_by">() != actor.userId) &&
            !co_await service::auth::ResourceAcl::hasAccess(c, actor, "edge_node", edgeNodeId, "write")) {
            service::common::fail(kPermissionDeniedErrorCode, "没有该 Edge 节点的操作权限", 403);
        }
        auto reportedKey = std::move(*edgeNode).take<"public_key">();
        publicKey = service::common::wireguard::validManagedKey(reportedKey) ? std::move(reportedKey) : std::string{};
        userId.clear();
    }
    const auto overlay = service::utils::network::parseCidr(network->get<"overlay_cidr">(), 16, 30);
    if (!overlay) {
        service::common::fail(kConfigCorruptedErrorCode, "VPN 网络 Overlay 配置损坏", 500);
    }
    std::vector<std::string> allowedRoutes;
    if (const auto& routes = payload.get<"allowedRoutes">()) {
        for (const auto& route : *routes) {
            allowedRoutes.emplace_back(route.view());
        }
    }
    if (allowedRoutes.size() > 64) {
        service::common::fail(kInvalidRequestErrorCode, "Peer 最多授权 64 条路由", 400);
    }
    co_await validateAllowedRoutes(c, networkId, allowedRoutes);
    const bool edge = peerType == "edge";
    const auto status = publicKey.empty() ? "pending" : "active";
    const auto allowedRoutesJson = jsonArray(allowedRoutes);
    co_await reclaimBeforeAllocation(c, networkId);

    struct Allocation final {
        std::string id;
        bool reused;
        std::int64_t revision;
    };

    auto [id, reused, revision] = co_await db(c, "coordination").in_transaction([&c, &networkId, &peerType, &edgeNodeId, &userId, &name, &publicKey, &allowedRoutesJson, &overlay, edge, status](ruvia::db_transaction& transaction) -> ruvia::task<Allocation> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
        if (edge) {
            const auto revokedFirst = ruvia::db_expr::case_when(
                { { ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"status">()) == "revoked",
                    ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer) } },
                ruvia::db_expr::value(0).cast(ruvia::db_data_type::integer)
            );
            auto existingQueryBuilder = transaction.repository<entities::VpnPeerEntity>().query_builder();
            existingQueryBuilder.select({ { "id", ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"id">()).cast(ruvia::db_data_type::text) }, entities::VpnPeerEntity::column<"status">().select() }).where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"network_id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"edge_node_id">()) == ruvia::db_expr::value(edgeNodeId).cast(ruvia::db_data_type::uuid)).order_by(revokedFirst).add_order_by(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"created_at">()), ruvia::order_direction::desc);
            existingQueryBuilder.add_select({ entities::VpnPeerEntity::column<"release_id">().select() });
            auto existing = co_await existingQueryBuilder.get_first();
            if (existing) {
                if (existing->get<"status">() != "revoked" || !existing->is_null<"release_id">()) {
                    service::common::fail(kAddressConflictErrorCode, "该 Edge 节点已经加入 VPN 网络", 409);
                }
                auto reusableEdgePeerId = std::move(*existing).take<"id">();
                using Peer = entities::VpnPeerEntity;
                auto reserve = transaction.repository<Peer>().update_builder();
                reserve.set(Peer::column<"updated_at">().set(ruvia::pg_expr::clock_timestamp()))
                    .set(Peer::column<"revoked_at">().set_null())
                    .set(Peer::column<"config_revision">().increment(1))
                    .where(Peer::column<"id">() == reusableEdgePeerId)
                    .and_where(Peer::column<"status">() == "revoked")
                    .and_where(Peer::column<"release_id">().is_null())
                    .returning({ Peer::column<"config_revision">().select() });
                auto generation = co_await reserve.get_scalar<std::int64_t>();
                if (!generation) {
                    service::common::fail(kAddressConflictErrorCode, "VPN Peer 正在撤销", 409);
                }
                co_return Allocation{ std::move(reusableEdgePeerId), true, *generation };
            }
        }
        auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
        const auto assigned = co_await allocateAddressFromDb(transaction, networkId, *overlay);
        const auto assignedText = service::utils::network::formatIpv4(assigned);
        const std::array<std::string_view, 11> insertColumns{ entities::VpnPeerEntity::column_name<"id">(), entities::VpnPeerEntity::column_name<"network_id">(), entities::VpnPeerEntity::column_name<"peer_type">(), entities::VpnPeerEntity::column_name<"edge_node_id">(), entities::VpnPeerEntity::column_name<"user_id">(), entities::VpnPeerEntity::column_name<"name">(), entities::VpnPeerEntity::column_name<"public_key">(), entities::VpnPeerEntity::column_name<"assigned_ipv4">(), entities::VpnPeerEntity::column_name<"allowed_routes">(), entities::VpnPeerEntity::column_name<"status">(), entities::VpnPeerEntity::column_name<"revoked_at">() };
        auto insertBuilder = transaction.repository<entities::VpnPeerEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(peerType), ruvia::db_expr::null_if(ruvia::db_expr::value(edgeNodeId).cast(ruvia::db_data_type::text), ruvia::db_expr::value("").cast(ruvia::db_data_type::text)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::null_if(ruvia::db_expr::value(userId).cast(ruvia::db_data_type::text), ruvia::db_expr::value("").cast(ruvia::db_data_type::text)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(name), ruvia::db_expr::value(publicKey), ruvia::db_expr::value(assignedText).cast(ruvia::db_data_type::inet), ruvia::db_expr::value(allowedRoutesJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value(edge ? "revoked" : status), ruvia::db_expr::null().cast(ruvia::db_data_type::timestamp_tz) });
        insertBuilder.insert_from(insertColumns, insertValues.query())
            .returning({ entities::VpnPeerEntity::column<"config_revision">().select() });
        const auto generation = co_await insertBuilder.get_scalar<std::int64_t>();
        co_return Allocation{ std::move(id), false, *generation };
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    if (edge) {
        std::exception_ptr failure;
        try {
            co_await syncEdgeRoutes(c, id, networkId, edgeNodeId, revision);
        } catch (...) {
            failure = std::current_exception();
        }
        if (failure) {
            if (!reused) {
                co_await discardEdgePeer(c, id, revision);
            }
            std::rethrow_exception(failure);
        }
        co_await db(c, "coordination").in_transaction([&name, &publicKey, &allowedRoutesJson, status, &id, revision](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
            auto reactivationBuilder = transaction.repository<entities::VpnPeerEntity>().update_builder();
            reactivationBuilder.set(entities::VpnPeerEntity::column<"name">().set(name)).set(entities::VpnPeerEntity::column<"public_key">().set(publicKey)).set(entities::VpnPeerEntity::column<"allowed_routes">().set(ruvia::db_expr::value(allowedRoutesJson).cast(ruvia::db_data_type::jsonb))).set(entities::VpnPeerEntity::column<"status">().set(status)).set(entities::VpnPeerEntity::column<"revoked_at">().set_null()).set(entities::VpnPeerEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"peer_type">()) == "edge").and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"status">()) == "revoked");
            reactivationBuilder.and_where(entities::VpnPeerEntity::column<"release_id">().is_null())
                .and_where(entities::VpnPeerEntity::column<"revoked_at">().is_null())
                .and_where(entities::VpnPeerEntity::column<"config_revision">() == revision);
            if ((co_await reactivationBuilder.execute()).affected_rows() == 0) {
                service::common::fail(kAddressConflictErrorCode, "该 Edge 节点已经加入 VPN 网络", 409);
            }
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }
    co_await service::audit::recordSuccess(db(c), c.worker_state<service::common::UuidV7State>(), c.userId, reused ? "vpn.peer.reactivate" : "vpn.peer.create", "vpn_peer", id);
    if (edge) {
        co_await queueEdgeConfig(c, id);
    } else {
        co_await reconcileHub(c);
    }
    co_return std::move(id);
}

ruvia::task<void> VpnPeerService::revoke(service::middleware::RequestContext& c, std::string_view id) {
    using Peer = entities::VpnPeerEntity;
    service::common::requireUuid(kInvalidRequestErrorCode, id, "VPN Peer ID 无效");
    auto current = db(c).repository<Peer>().query_builder();
    current.select({ Peer::column<"network_id">().select(), Peer::column<"status">().select(), Peer::column<"release_id">().select(), Peer::column<"config_revision">().select() })
        .where(Peer::column<"id">() == id);
    const auto snapshot = co_await current.get_first();
    if (!snapshot || (snapshot->get<"status">() == "revoked" && snapshot->is_null<"release_id">())) {
        service::common::fail(kNotFoundErrorCode, "VPN Peer 不存在或已撤销", 404);
    }
    co_await requireNetworkAccess(c, snapshot->get<"network_id">(), "manage");
    if (!snapshot->is_null<"release_id">()) {
        // A retry must never revoke a subsequently reactivated Edge.
        co_await reconcileHub(c);
        co_return;
    }
    auto update = db(c).repository<Peer>().update_builder();
    update.set(Peer::column<"status">().set("revoked"))
        .set(Peer::column<"revoked_at">().set_now())
        .set(Peer::column<"updated_at">().set_now())
        .where(Peer::column<"id">() == id)
        .and_where(Peer::column<"status">() != "revoked")
        .and_where(Peer::column<"config_revision">() == snapshot->get<"config_revision">())
        .returning({ Peer::column<"edge_node_id">().select() });
    const auto peer = co_await update.get_first();
    if (!peer) {
        service::common::fail(kStateConflictErrorCode, "VPN Peer 已变更，请刷新后重试", 409);
    }
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await service::audit::recordSuccess(db(c), c.worker_state<service::common::UuidV7State>(), c.userId, "vpn.peer.revoke", "vpn_peer", id);
    if (!peer->is_null<"edge_node_id">()) {
        co_await queueEdgeConfig(c, id);
    } else {
        co_await reconcileHub(c);
    }
}

ruvia::task<void> VpnPeerService::sync(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "VPN Peer ID 无效");
    auto currentBuilder = db(c).repository<entities::VpnPeerEntity>().query_builder();
    currentBuilder.select({ entities::VpnPeerEntity::column<"edge_node_id">().select(), entities::VpnPeerEntity::column<"peer_type">().select(), entities::VpnPeerEntity::column<"status">().select(), { "network_id", ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) } }).where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
    const auto peer = co_await currentBuilder.get_first();
    if (!peer) {
        service::common::fail(kNotFoundErrorCode, "VPN Peer 不存在", 404);
    }
    if (peer->get<"peer_type">() != "edge") {
        service::common::fail(kInvalidRequestErrorCode, "只有 Edge Peer 支持重新下发", 400);
    }
    if (peer->get<"status">() == "revoked") {
        service::common::fail(kStateConflictErrorCode, "VPN Peer 已撤销", 409);
    }
    const auto edgeNodeId = peer->is_null<"edge_node_id">() ? std::string_view{} : std::string_view(peer->get<"edge_node_id">());
    const auto& networkId = peer->get<"network_id">();
    co_await requireNetworkAccess(c, networkId, "write");
    co_await syncEdgeRoutes(c, id, networkId, edgeNodeId);
    co_await queueEdgeConfig(c, id);
}

} // namespace service::vpn
