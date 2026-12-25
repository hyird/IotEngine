#include "service/modules/vpn/peer/peer.service.h"

#include <array>
#include <chrono>
#include <cstdint>
#include <exception>
#include <optional>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/vpn.port.h"
#include "service/common/vpn/wireguard.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/vpn.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/audit/audit.service.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/vpn/control.internal.h"
#include "service/modules/vpn/network/network.internal.h"
#include "service/modules/vpn/query.internal.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.error.h"
#include "service/utils/network.h"

namespace service::vpn {

namespace {

ruvia::task<service::common::Result<void>> validateAllowedRoutes(
    service::middleware::RequestContext& c,
    std::string_view networkId,
    const ruvia::model_array<ruvia::model_string>& routes
) {
    if (routes.empty()) {
        co_return service::common::Result<void>{};
    }
    for (const auto& route : routes) {
        if (!service::utils::network::parseCidr(route.view(), 1, 30)) {
            co_return service::common::err(kInvalidRequestErrorCode, "Peer 授权路由 CIDR 无效", 400);
        }
    }
    auto queryBuilder = db(c).repository<service::entities::VpnRouteEntity>().query_builder();
    queryBuilder.select({ service::entities::VpnRouteEntity::column<"virtual_cidr">().select() })
        .where(service::entities::VpnRouteEntity::column<"network_id">() == networkId)
        .and_where(service::entities::VpnRouteEntity::column<"enabled">().is_true())
        .and_where(service::entities::VpnRouteEntity::column<"status">() == "active");
    auto permittedRoutes = co_await queryBuilder.get_scalars<std::string>();
    std::unordered_set<std::string_view> allowed;
    allowed.reserve(permittedRoutes.size());
    for (const auto& route : permittedRoutes) {
        allowed.emplace(route);
    }
    for (const auto& route : routes) {
        if (!allowed.contains(route.view())) {
            co_return service::common::err(kPermissionDeniedErrorCode, "Peer 授权路由不属于该 VPN 网络", 403);
        }
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> syncEdgeRoutes(service::middleware::RequestContext& c, std::string_view peerId, std::string_view networkId, std::string_view edgeNodeId, std::optional<message::vpn::EdgeRouteSync::Registration> registration = {}) {
    const auto& port = c.worker_state<service::common::VpnControlPort>();
    if (!port) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "VPN control port is not registered", 503);
    }
    const message::vpn::EdgeRouteSync request{ peerId, networkId, edgeNodeId, c.userId, registration };
    co_return co_await port.syncEdgeRoutes(service::common::connectionContext(c), request);
}

ruvia::task<void> discardEdgePeer(service::middleware::RequestContext& c, std::string_view id, std::int64_t revision, std::string_view edgeNodeId) {
    const auto discard = [id, revision](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
        auto removalBuilder = transaction.repository<service::entities::VpnPeerEntity>().delete_builder();
        removalBuilder.where(ruvia::db_expr::column(service::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::entities::VpnPeerEntity::column_name<"peer_type">()) == "edge").and_where(ruvia::db_expr::column(service::entities::VpnPeerEntity::column_name<"status">()) == service::message::vpn::vpnPeerStatusText(service::message::vpn::VpnPeerStatus::Revoked));
        removalBuilder.and_where(service::entities::VpnPeerEntity::column<"release_id">().is_null())
            .and_where(service::entities::VpnPeerEntity::column<"revoked_at">().is_null())
            .and_where(service::entities::VpnPeerEntity::column<"config_revision">() == revision);
        co_return (co_await removalBuilder.execute()).affected_rows() != 0;
    };
    (void)co_await infra::database::commitAndNotify(infra::database::onRow<service::entities::VpnPeerEntity>(c, id), discard, [&](bool removed) {
        if (removed) {
            common::changed(c, message::live::topic::kEdge, edgeNodeId);
        }
    });
}
} // namespace

ruvia::task<service::common::Result<ruvia::model_array<ruvia::json_value>>> VpnPeerService::list(
    service::middleware::RequestContext& c,
    std::optional<std::string_view> networkId,
    std::optional<std::string_view> edgeNodeId
) {
    auto queryBuilder = db(c).repository<service::entities::VpnPeerEntity>().query_builder("p");
    queryBuilder.select({ { "id", ruvia::pg_expr::jsonb_build_object({ jsonKey("id"), service::entities::VpnPeerEntity::column<"id">("p").to_expr(), jsonKey("networkId"), service::entities::VpnPeerEntity::column<"network_id">("p").to_expr(), jsonKey("peerType"), service::entities::VpnPeerEntity::column<"peer_type">("p").to_expr(), jsonKey("edgeNodeId"), service::entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr(), jsonKey("userId"), service::entities::VpnPeerEntity::column<"user_id">("p").to_expr(), jsonKey("name"), service::entities::VpnPeerEntity::column<"name">("p").to_expr(), jsonKey("publicKey"), service::entities::VpnPeerEntity::column<"public_key">("p").to_expr(), jsonKey("assignedIpv4"), ruvia::db_expr::call("host", { service::entities::VpnPeerEntity::column<"assigned_ipv4">("p").to_expr() }), jsonKey("allowedRoutes"), service::entities::VpnPeerEntity::column<"allowed_routes">("p").to_expr(), jsonKey("status"), service::entities::VpnPeerEntity::column<"status">("p").to_expr(), jsonKey("configRevision"), service::entities::VpnPeerEntity::column<"config_revision">("p").to_expr(), jsonKey("lastHandshakeAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::VpnPeerEntity::column<"last_handshake_at">("p").to_expr() }), jsonKey("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::VpnPeerEntity::column<"created_at">("p").to_expr() }) }) } });
    if (networkId && !networkId->empty()) {
        if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, *networkId, "VPN 网络 ID 无效"); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        queryBuilder.where(service::entities::VpnPeerEntity::column<"network_id">("p").to_expr() == ruvia::db_expr::value(*networkId).cast(ruvia::db_data_type::uuid));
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
        queryBuilder.and_where(vpnReadScope(*actor, service::entities::VpnPeerEntity::column<"network_id">("p").to_expr(), service::entities::VpnPeerEntity::column<"edge_node_id">("p").to_expr()));
    }
    queryBuilder.order_by(service::entities::VpnPeerEntity::column<"created_at">("p").desc()).limit(1000);
    co_return jsonObjectList(co_await queryBuilder.get_scalars<std::string>());
}

ruvia::task<service::common::Result<std::string>> VpnPeerService::create(service::middleware::RequestContext& c, const VpnPeerBody& payload) {
    using service::message::vpn::parseVpnPeerStatus;
    using service::message::vpn::VpnPeerAction;
    using service::message::vpn::VpnPeerStateMachine;
    using service::message::vpn::VpnPeerStatus;
    using service::message::vpn::vpnPeerStatusText;

    const auto defaultNetwork = co_await ensureDefaultNetwork(c);
    if (!defaultNetwork) {
        co_return service::common::err(defaultNetwork.error());
    }
    const auto& networkId = *defaultNetwork;
    const auto requestedNetworkId = optionalVpnText(payload.get<"networkId">());
    if (requestedNetworkId) {
        if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, *requestedNetworkId, "VPN 网络 ID 无效"); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        if (*requestedNetworkId != networkId) {
            co_return service::common::err(kStateConflictErrorCode, "VPN 仅使用默认 iot-server 网络", 409);
        }
    }
    if (auto access = co_await requireNetworkAccess(c, networkId, "write"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const std::string peerType(payload.get<"peerType">().view());
    if (peerType != "windows" && peerType != "edge") {
        co_return service::common::err(kInvalidRequestErrorCode, "Peer 类型只支持 windows 或 edge", 400);
    }
    const std::string name(payload.get<"name">().view());
    auto publicKey = optionalVpnText(payload.get<"publicKey">()).value_or("");
    if (!publicKey.empty() && !service::common::wireguard::validManagedKey(publicKey)) {
        co_return service::common::err(kInvalidRequestErrorCode, "WireGuard 公钥格式无效", 400);
    }
    std::string edgeNodeId;
    std::string userId = c.userId;
    if (peerType == "edge") {
        edgeNodeId = optionalVpnText(payload.get<"edgeNodeId">()).value_or("");
        if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, edgeNodeId, "Edge 节点 ID 无效"); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
    } else if (publicKey.empty()) {
        co_return service::common::err(kInvalidRequestErrorCode, "Windows Peer 必须提供公钥", 400);
    }
    auto networkQueryBuilder = db(c).repository<service::entities::VpnNetworkEntity>().query_builder();
    networkQueryBuilder.select({ service::entities::VpnNetworkEntity::column<"overlay_cidr">().select(), service::entities::VpnNetworkEntity::column<"status">().select() }).where(ruvia::db_expr::column(service::entities::VpnNetworkEntity::column_name<"id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null());
    const auto network = co_await networkQueryBuilder.get_first();
    if (!network) {
        co_return service::common::err(kNotFoundErrorCode, "VPN 网络不存在", 404);
    }
    if (network->get<"status">() != "enabled") {
        co_return service::common::err(kStateConflictErrorCode, "VPN 网络已停用", 409);
    }
    if (peerType == "edge") {
        using Node = service::entities::EdgeNodeEntity;
        auto edgeQueryBuilder = db(c).repository<Node>().query_builder();
        edgeQueryBuilder.select({ Node::column<"approved_by">().select() })
            .where(Node::column<"id">() == edgeNodeId)
            .and_where(Node::column<"enrollment_status">() == "approved");
        const auto edgeNode = co_await edgeQueryBuilder.get_first();
        if (!edgeNode) {
            co_return service::common::err(kNotFoundErrorCode, "Edge 节点不存在或尚未批准", 404);
        }
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (!actor) {
            co_return service::common::err(actor.error());
        }
        if (!actor->superadmin && (edgeNode->is_null<"approved_by">() || edgeNode->get<"approved_by">() != actor->userId) &&
            !co_await service::auth::ResourceAcl::hasAccess(c, *actor, "edge_node", edgeNodeId, "write")) {
            co_return service::common::err(kPermissionDeniedErrorCode, "没有该 Edge 节点的操作权限", 403);
        }
        // Only the capability locked with the mapping may supply an Edge key.
        publicKey.clear();
        userId.clear();
    }
    const auto overlay = service::utils::network::parseCidr(network->get<"overlay_cidr">(), 16, 30);
    if (!overlay) {
        co_return service::common::err(kConfigCorruptedErrorCode, "VPN 网络 Overlay 配置损坏", 500);
    }
    const auto& routes = payload.get<"allowedRoutes">();
    if (routes) {
        if (auto valid = co_await validateAllowedRoutes(c, networkId, *routes); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
    }
    const bool edge = peerType == "edge";
    const auto allowedRoutesJson = routes ? ruvia::to_json(*routes) : ruvia::to_json(ruvia::model_array<ruvia::model_string>{});
    if (auto reclaimed = co_await reclaimBeforeAllocation(c, networkId); !reclaimed) {
        co_return service::common::err(std::move(reclaimed.error()));
    }
    const auto& control = c.worker_state<common::VpnControlPort>();
    if (!control) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "VPN control port is not registered", 503);
    }

    struct Allocation final {
        std::string id;
        bool reused;
        std::int64_t revision;
    };

    using Peer = service::entities::VpnPeerEntity;
    const auto reserve = [&](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<Allocation>> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
        if (edge) {
            auto current = transaction.repository<Peer>().query_builder();
            current.select({ Peer::column<"id">().select(), Peer::column<"status">().select(), Peer::column<"release_id">().select(), Peer::column<"revoked_at">().select(), Peer::column<"config_revision">().select() })
                .where(Peer::column<"network_id">() == networkId)
                .and_where(Peer::column<"edge_node_id">() == edgeNodeId);
            if (auto existing = co_await current.get_first()) {
                const auto currentStatus = parseVpnPeerStatus(existing->get<"status">());
                if (!currentStatus || !VpnPeerStateMachine::transition(*currentStatus, VpnPeerAction::Reactivate) ||
                    !existing->is_null<"release_id">() || existing->is_null<"revoked_at">()) {
                    co_return service::common::err(kAddressConflictErrorCode, "该 Edge 节点已经加入 VPN 网络或正在注册", 409);
                }
                // A formal revocation already reserves this identity. Do not
                // turn it into an expiring row or supersede its stop on failure.
                const auto revision = existing->get<"config_revision">();
                co_return Allocation{ std::move(*existing).take<"id">(), true, revision };
            }
        }
        auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
        const auto assigned = co_await allocateAddressFromDb(transaction, networkId, *overlay);
        if (!assigned) {
            co_return service::common::err(assigned.error());
        }
        const auto assignedText = service::utils::network::formatIpv4(*assigned);
        const std::array<std::string_view, 10> insertColumns{
            Peer::column_name<"id">(),
            Peer::column_name<"network_id">(),
            Peer::column_name<"peer_type">(),
            Peer::column_name<"edge_node_id">(),
            Peer::column_name<"user_id">(),
            Peer::column_name<"name">(),
            Peer::column_name<"public_key">(),
            Peer::column_name<"assigned_ipv4">(),
            Peer::column_name<"allowed_routes">(),
            Peer::column_name<"status">()
        };
        auto insertBuilder = transaction.repository<Peer>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        const auto optionalUuid = [](std::string_view value) {
            return (value.empty() ? ruvia::db_expr::null() : ruvia::db_expr::value(value)).cast(ruvia::db_data_type::uuid);
        };
        const auto initialStatus = vpnPeerStatusText(edge ? VpnPeerStatus::Revoked : VpnPeerStatus::Active);
        insertValues.row({ ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(peerType), optionalUuid(edgeNodeId), optionalUuid(userId), ruvia::db_expr::value(name), ruvia::db_expr::value(publicKey), ruvia::db_expr::value(assignedText).cast(ruvia::db_data_type::inet), ruvia::db_expr::value(allowedRoutesJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value(initialStatus) });
        insertBuilder.insert_from(insertColumns, insertValues.query())
            .returning({ Peer::column<"config_revision">().select() });
        const auto revision = co_await insertBuilder.get_scalar<std::int64_t>();
        co_return Allocation{ std::move(id), false, revision.value() };
    };
    // PostgreSQL's default updated_at is the transaction start. A conservative
    // local deadline is rechecked against that clock before any deletion.
    const auto expiry = std::chrono::steady_clock::now() + std::chrono::milliseconds(message::vpn::kEdgeReservationMs);
    const auto track = [&] {
        control.trackReservation(common::connectionContext(c), expiry);
    };
    auto allocation = co_await infra::database::commitOrRecover(infra::database::onLock(c, message::lock::kVpnAddressAllocation), reserve, [&](const Allocation& result) {
        if (!edge) {
            common::changed(c, message::vpn::kHubReleaseTopic);
        } else if (!result.reused) {
            track();
        }
    });
    if (!allocation) {
        co_return service::common::err(std::move(allocation.error()));
    }
    auto& [id, reused, revision] = *allocation;
    if (edge) {
        if (!reused) {
            track();
            common::changed(c, message::live::topic::kEdge, edgeNodeId);
        }
        std::exception_ptr failure;
        std::optional<service::common::DomainError> syncError;
        try {
            const message::vpn::EdgeRouteSync::Registration registration{ revision, name, allowedRoutesJson };
            if (auto synced = co_await syncEdgeRoutes(c, id, networkId, edgeNodeId, registration); !synced) {
                syncError = std::move(synced.error());
            }
        } catch (...) {
            failure = std::current_exception();
        }
        if (failure) {
            if (!reused) {
                co_await discardEdgePeer(c, id, revision, edgeNodeId);
            }
            std::rethrow_exception(failure);
        }
        if (syncError) {
            if (!reused) {
                co_await discardEdgePeer(c, id, revision, edgeNodeId);
            }
            co_return service::common::err(std::move(*syncError));
        }
    }
    if (auto reconciled = co_await reconcileHub(c); !reconciled) {
        co_return service::common::err(std::move(reconciled.error()));
    }
    co_await service::audit::recordSuccess(db(c), c.worker_state<service::common::UuidV7State>(), c.userId, reused ? "vpn.peer.reactivate" : "vpn.peer.create", "vpn_peer", id);
    co_return std::move(id);
}

ruvia::task<service::common::Result<void>> VpnPeerService::revoke(service::middleware::RequestContext& c, std::string_view id) {
    using Peer = service::entities::VpnPeerEntity;
    using service::message::vpn::parseVpnPeerStatus;
    using service::message::vpn::VpnPeerAction;
    using service::message::vpn::VpnPeerStateMachine;
    using service::message::vpn::VpnPeerStatus;
    using service::message::vpn::vpnPeerStatusText;

    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "VPN Peer ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    auto current = db(c).repository<Peer>().query_builder();
    current.select({ Peer::column<"id">().select(), Peer::column<"network_id">().select(), Peer::column<"status">().select(), Peer::column<"release_id">().select(), Peer::column<"config_revision">().select(), Peer::column<"edge_node_id">().select() })
        .where(Peer::column<"id">() == id);
    const auto snapshot = co_await current.get_first();
    const auto currentStatus = snapshot ? parseVpnPeerStatus(snapshot->get<"status">()) : std::nullopt;
    if (!snapshot || (currentStatus == VpnPeerStatus::Revoked && snapshot->is_null<"release_id">())) {
        co_return service::common::err(kNotFoundErrorCode, "VPN Peer 不存在或已撤销", 404);
    }
    if (auto access = co_await requireNetworkAccess(c, snapshot->get<"network_id">(), "manage"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    if (!snapshot->is_null<"release_id">()) {
        // A retry must never revoke a subsequently reactivated Edge.
        if (auto reconciled = co_await reconcileHub(c); !reconciled) {
            co_return service::common::err(std::move(reconciled.error()));
        }
        co_return service::common::Result<void>{};
    }
    const auto nextStatus = currentStatus
        ? VpnPeerStateMachine::transition(*currentStatus, VpnPeerAction::CompleteRevoke)
        : std::nullopt;
    const auto revokedText = vpnPeerStatusText(nextStatus.value_or(VpnPeerStatus::Revoked));
    const auto revoke = [&c, &snapshot, id, revokedText](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<void>> {
        auto update = transaction.repository<Peer>().update_builder();
        update.set(Peer::column<"status">().set(revokedText))
            .set(Peer::column<"revoked_at">().set_now())
            .set(Peer::column<"updated_at">().set_now())
            .where(Peer::column<"id">() == id)
            .and_where(Peer::column<"status">() != revokedText)
            .and_where(Peer::column<"config_revision">() == snapshot->get<"config_revision">());
        if (!snapshot->is_null<"edge_node_id">()) {
            update.set(Peer::column<"config_pending_by">().set(c.userId))
                .set(Peer::column<"config_revision">().increment(1));
        }
        if (!(co_await update.execute()).affected_rows()) {
            co_return service::common::err(kStateConflictErrorCode, "VPN Peer 已变更，请刷新后重试", 409);
        }
        co_return service::common::Result<void>{};
    };
    const auto notify = [&] {
        if (snapshot->is_null<"edge_node_id">()) {
            common::changed(c, message::live::topic::kVpnDesktop, snapshot->get<"id">());
        } else {
            common::changed(c, message::live::topic::kVpn, snapshot->get<"network_id">());
        }
    };
    if (auto revoked = co_await infra::database::commitOrRecover(infra::database::onRow<Peer>(c, id), revoke, [&] {
            common::changed(c, message::vpn::kHubReleaseTopic);
            notify();
        });
        !revoked) {
        co_return service::common::err(std::move(revoked.error()));
    }
    notify();
    // One synchronous claim consumes both the durable release and Edge stop.
    // The Hub schedules its own retry only on failure.
    if (auto reconciled = co_await reconcileHub(c); !reconciled) {
        co_return service::common::err(std::move(reconciled.error()));
    }
    co_await service::audit::recordSuccess(db(c), c.worker_state<service::common::UuidV7State>(), c.userId, "vpn.peer.revoke", "vpn_peer", id);
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> VpnPeerService::sync(service::middleware::RequestContext& c, std::string_view id) {
    using service::message::vpn::parseVpnPeerStatus;
    using service::message::vpn::VpnPeerStatus;

    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "VPN Peer ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    auto currentBuilder = db(c).repository<service::entities::VpnPeerEntity>().query_builder();
    currentBuilder.select({ service::entities::VpnPeerEntity::column<"edge_node_id">().select(), service::entities::VpnPeerEntity::column<"peer_type">().select(), service::entities::VpnPeerEntity::column<"status">().select(), { "network_id", ruvia::db_expr::column(service::entities::VpnPeerEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) } }).where(ruvia::db_expr::column(service::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
    const auto peer = co_await currentBuilder.get_first();
    if (!peer) {
        co_return service::common::err(kNotFoundErrorCode, "VPN Peer 不存在", 404);
    }
    if (peer->get<"peer_type">() != "edge") {
        co_return service::common::err(kInvalidRequestErrorCode, "只有 Edge Peer 支持重新下发", 400);
    }
    if (parseVpnPeerStatus(peer->get<"status">()) == VpnPeerStatus::Revoked) {
        co_return service::common::err(kStateConflictErrorCode, "VPN Peer 已撤销", 409);
    }
    const auto edgeNodeId = peer->is_null<"edge_node_id">() ? std::string_view{} : std::string_view(peer->get<"edge_node_id">());
    const auto& networkId = peer->get<"network_id">();
    if (auto access = co_await requireNetworkAccess(c, networkId, "write"); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    if (auto synced = co_await syncEdgeRoutes(c, id, networkId, edgeNodeId); !synced) {
        co_return service::common::err(std::move(synced.error()));
    }
    if (auto reconciled = co_await reconcileHub(c); !reconciled) {
        co_return service::common::err(std::move(reconciled.error()));
    }
    co_return service::common::Result<void>{};
}

} // namespace service::vpn
