#include "service/modules/vpn/desktop/config.service.h"

#include <array>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>

#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/vpn.entity.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/vpn/query.internal.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.error.h"

namespace service::vpn {

namespace {

// The lease preflight and the first subscribed snapshot have the same owner
// and Hub requirements, but only a snapshot needs the route aggregates.
auto desktopPeerQuery(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = db(c).repository<service::entities::VpnPeerEntity>().query_builder("peer");
    queryBuilder.select({ service::entities::VpnPeerEntity::column<"network_id">("peer").select(), service::entities::VpnNetworkEntity::column<"hub_public_key">("network").select(), service::entities::VpnNetworkEntity::column<"hub_endpoint">("network").select() }).join<service::entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", service::entities::VpnNetworkEntity::column<"id">("network") == service::entities::VpnPeerEntity::column<"network_id">("peer")).where(service::entities::VpnPeerEntity::column<"id">("peer").to_expr() == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(service::entities::VpnPeerEntity::column<"user_id">("peer").to_expr() == ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid)).and_where(service::entities::VpnPeerEntity::column<"peer_type">("peer").to_expr() == "windows").and_where(service::entities::VpnPeerEntity::column<"client_managed">("peer").to_expr() == true).and_where(service::entities::VpnPeerEntity::column<"status">("peer").to_expr() == "active").and_where(service::entities::VpnNetworkEntity::column<"deleted_at">("network").is_null());
    return queryBuilder;
}

template <typename Row>
service::common::Result<void> checkUsableConfig(const Row& config) {
    if (!config) {
        return service::common::err(kNotFoundErrorCode, "Windows VPN 配置不存在或不属于当前用户", 404);
    }
    if (!service::common::wireguard::validManagedKey(config->template get<"hub_public_key">()) || config->template get<"hub_endpoint">().empty()) {
        return service::common::err(kRuntimeUnavailableErrorCode, "VPN Hub 尚未配置完成", 503);
    }
    return {};
}

} // namespace

ruvia::task<service::common::Result<ruvia::model_boxed_array<VpnDesktopDevice>>> VpnDesktopConfigService::devices(service::middleware::RequestContext& c) {
    const auto& edge = c.worker_state<common::EdgeNodePort>();
    if (!edge) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "Edge operation port is not registered", 503);
    }
    ruvia::db_query routeQuery;
    const std::array routeOrder{
        service::entities::VpnRouteEntity::column<"virtual_cidr">("route").asc()
    };
    routeQuery
        .select(ruvia::pg_expr::jsonb_agg(service::entities::VpnRouteEntity::column<"virtual_cidr">("route").to_expr(), routeOrder))
        .from(service::entities::VpnRouteEntity::table_name(), "route")
        .where(service::entities::VpnRouteEntity::column<"edge_peer_id">("route") == service::entities::VpnPeerEntity::column<"id">("peer"))
        .and_where(service::entities::VpnRouteEntity::column<"network_id">("route") == service::entities::VpnNetworkEntity::column<"id">("network"))
        .and_where(service::entities::VpnRouteEntity::column<"enabled">("route").to_expr() == ruvia::db_expr::value(true))
        .and_where(service::entities::VpnRouteEntity::column<"status">("route") == "active");
    const auto emptyRoutes = ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    auto queryBuilder = db(c).repository<service::entities::EdgeNodeEntity>().query_builder("edge");
    using Edge = service::entities::EdgeNodeEntity;
    queryBuilder.select({ Edge::column<"id">("edge").select(), Edge::column<"name">("edge").coalesce_text(), Edge::column<"imei">("edge").select(), { "virtualCidrs", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(routeQuery), emptyRoutes }) }, { "assignedIpv4", ruvia::db_expr::call("host", { service::entities::VpnPeerEntity::column<"assigned_ipv4">("peer").to_expr() }) } }).join<service::entities::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", service::entities::VpnPeerEntity::column<"edge_node_id">("peer") == service::entities::EdgeNodeEntity::column<"id">("edge")).join<service::entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", service::entities::VpnNetworkEntity::column<"id">("network") == service::entities::VpnPeerEntity::column<"network_id">("peer")).where(service::entities::VpnPeerEntity::column<"peer_type">("peer").to_expr() == "edge").and_where(service::entities::VpnPeerEntity::column<"status">("peer").to_expr() == "active").and_where(service::entities::EdgeNodeEntity::column<"enrollment_status">("edge").to_expr() == "approved").and_where(service::entities::VpnNetworkEntity::column<"name">("network").to_expr() == service::message::vpn::kDefaultNetworkName).and_where(service::entities::VpnNetworkEntity::column<"status">("network").to_expr() == "enabled").and_where(service::entities::VpnNetworkEntity::column<"deleted_at">("network").is_null());
    if (!actor->superadmin) {
        const auto netOwner = service::entities::VpnNetworkEntity::column<"created_by">("network").to_expr() == ruvia::db_expr::value(actor->userId).cast(ruvia::db_data_type::uuid);
        const auto netGrant = ruvia::db_expr::binary(service::entities::VpnNetworkEntity::column<"id">("network").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(*actor, "vpn_network", "control")))
                                  .is_true();
        const auto edgeOwner = service::entities::EdgeNodeEntity::column<"approved_by">("edge").to_expr() == ruvia::db_expr::value(actor->userId).cast(ruvia::db_data_type::uuid);
        const auto edgeGrant = ruvia::db_expr::binary(service::entities::EdgeNodeEntity::column<"id">("edge").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(*actor, "edge_node", "read")))
                                   .is_true();
        queryBuilder.and_where(((netOwner || netGrant) || edgeOwner) || edgeGrant);
    }
    queryBuilder.order_by(ruvia::db_expr::coalesce({ service::entities::EdgeNodeEntity::column<"name">("edge").to_expr(), ruvia::db_expr::value("") })).add_order_by(service::entities::EdgeNodeEntity::column<"id">("edge").asc());
    auto rows = co_await queryBuilder.get_many<entities::DesktopDevice>();
    ruvia::model_boxed_array<VpnDesktopDevice> result;
    result.reserve(rows.size());
    for (auto& row : rows) {
        auto& device = result.emplace_back(ruvia::from_entity<VpnDesktopDevice>(std::move(row)));
        device.set<"online">(edge.connected(device.get<"id">().view()));
    }
    co_return result;
}

ruvia::task<service::common::Result<void>> VpnDesktopConfigService::requireReady(service::middleware::RequestContext& c, std::string_view id) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "VPN Peer ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    auto queryBuilder = desktopPeerQuery(c, id);
    co_return checkUsableConfig(co_await queryBuilder.get_first<entities::DesktopPeerAccess>());
}

ruvia::task<service::common::Result<VpnDesktopConfigService::Config>> VpnDesktopConfigService::config(service::middleware::RequestContext& c, std::string_view id) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, id, "VPN Peer ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    auto queryBuilder = desktopPeerQuery(c, id);
    ruvia::db_query selectionQuery;
    const std::array selectionOrder{
        service::entities::VpnPeerEdgeSelectionEntity::column<"edge_node_id">("selection").asc()
    };
    selectionQuery
        .select(ruvia::pg_expr::jsonb_agg(service::entities::VpnPeerEdgeSelectionEntity::column<"edge_node_id">("selection").to_expr(), selectionOrder))
        .from(service::entities::VpnPeerEdgeSelectionEntity::table_name(), "selection")
        .where(service::entities::VpnPeerEdgeSelectionEntity::column<"peer_id">("selection") == service::entities::VpnPeerEntity::column<"id">("peer"));

    constexpr std::string_view kAllowedRouteColumn = "route";
    ruvia::db_query routeAccess;
    routeAccess
        .select(service::entities::VpnEffectiveRouteAccessEntity::column<"virtual_cidr">("access").as(kAllowedRouteColumn))
        .from(service::entities::VpnEffectiveRouteAccessEntity::table_name(), "access")
        .where(service::entities::VpnEffectiveRouteAccessEntity::column<"peer_id">("access") == service::entities::VpnPeerEntity::column<"id">("peer"));
    ruvia::db_query edgeAccess;
    edgeAccess
        .select(service::entities::VpnEffectiveEdgeAccessEntity::column<"edge_address">("access").to_expr().concat(ruvia::db_expr::value("/32").cast(ruvia::db_data_type::text)))
        .from(service::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
        .where(service::entities::VpnEffectiveEdgeAccessEntity::column<"peer_id">("access") == service::entities::VpnPeerEntity::column<"id">("peer"));
    ruvia::db_query hubAccess;
    hubAccess
        .select(ruvia::db_expr::value(service::message::vpn::kHubRoute).cast(ruvia::db_data_type::text))
        .from(service::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
        .where(service::entities::VpnEffectiveEdgeAccessEntity::column<"peer_id">("access") == service::entities::VpnPeerEntity::column<"id">("peer"));
    routeAccess.combine(ruvia::db_set_operation::union_, edgeAccess);
    routeAccess.combine(ruvia::db_set_operation::union_, hubAccess);

    ruvia::db_query allowedQuery;
    const std::array allowedOrder{
        ruvia::db_order_term{ ruvia::db_expr::table_column("allowed", kAllowedRouteColumn) }
    };
    allowedQuery
        .select(ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("allowed", kAllowedRouteColumn), allowedOrder))
        .from(routeAccess, "allowed");

    ruvia::db_query edgeAddressQuery;
    const std::array edgeAddressOrder{
        service::entities::VpnEffectiveEdgeAccessEntity::column<"edge_address">("access").asc()
    };
    edgeAddressQuery
        .select(ruvia::pg_expr::jsonb_agg(service::entities::VpnEffectiveEdgeAccessEntity::column<"edge_address">("access").to_expr(), edgeAddressOrder))
        .from(service::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
        .where(service::entities::VpnEffectiveEdgeAccessEntity::column<"peer_id">("access") == service::entities::VpnPeerEntity::column<"id">("peer"));

    const auto emptyRoutes = ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
    const auto networkEnabled = service::entities::VpnNetworkEntity::column<"status">("network").to_expr() == "enabled";
    const auto allowedRoutes = ruvia::db_expr::case_when(
        { { networkEnabled,
            ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(allowedQuery), emptyRoutes }) } },
        emptyRoutes
    );
    const auto edgeAddresses = ruvia::db_expr::case_when(
        { { networkEnabled,
            ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(edgeAddressQuery), emptyRoutes }) } },
        emptyRoutes
    );
    queryBuilder.add_select({ { "document", ruvia::pg_expr::jsonb_build_object({ jsonKey("peerId"), service::entities::VpnPeerEntity::column<"id">("peer").to_expr(), jsonKey("name"), service::entities::VpnPeerEntity::column<"name">("peer").to_expr(), jsonKey("publicKey"), service::entities::VpnPeerEntity::column<"public_key">("peer").to_expr(), jsonKey("networkEnabled"), networkEnabled, jsonKey("assignedIpv4"), ruvia::db_expr::call("host", { service::entities::VpnPeerEntity::column<"assigned_ipv4">("peer").to_expr() }), jsonKey("hubPublicKey"), service::entities::VpnNetworkEntity::column<"hub_public_key">("network").to_expr(), jsonKey("hubEndpoint"), service::entities::VpnNetworkEntity::column<"hub_endpoint">("network").to_expr(), jsonKey("hubListenPort"), service::entities::VpnNetworkEntity::column<"hub_listen_port">("network").to_expr(), jsonKey("mtu"), ruvia::db_expr::value(1280).cast(ruvia::db_data_type::integer), jsonKey("persistentKeepalive"), ruvia::db_expr::value(30).cast(ruvia::db_data_type::integer), jsonKey("configRevision"), service::entities::VpnPeerEntity::column<"config_revision">("peer").to_expr(), jsonKey("edgeNodeIds"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(selectionQuery), emptyRoutes }), jsonKey("allowedRoutes"), allowedRoutes, jsonKey("edgeAddresses"), edgeAddresses }) } });
    auto config = co_await queryBuilder.get_first<entities::DesktopPeerConfig>();
    if (auto usable = checkUsableConfig(config); !usable) {
        co_return service::common::err(std::move(usable.error()));
    }
    co_return Config{ ruvia::parse_json<VpnDesktopConfig>(config->get<"document">()).value(), std::move(*config).take<"network_id">() };
}

} // namespace service::vpn
