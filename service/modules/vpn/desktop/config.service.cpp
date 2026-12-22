#include "service/modules/vpn/desktop/config.service.h"

#include <array>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/vpn/query.internal.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.error.h"

namespace service::vpn {

namespace {

// The lease preflight and the first subscribed snapshot have the same owner
// and Hub requirements, but only a snapshot needs the route aggregates.
auto desktopPeerQuery(service::middleware::RequestContext& c, std::string_view id) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "VPN Peer ID 无效");
    auto queryBuilder = db(c).repository<entities::VpnPeerEntity>().query_builder("peer");
    queryBuilder.select({ entities::VpnPeerEntity::column<"network_id">("peer").select(), entities::VpnNetworkEntity::column<"hub_public_key">("network").select(), entities::VpnNetworkEntity::column<"hub_endpoint">("network").select() }).join<entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", entities::VpnNetworkEntity::column<"id">("network") == entities::VpnPeerEntity::column<"network_id">("peer")).where(entities::VpnPeerEntity::column<"id">("peer").to_expr() == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(entities::VpnPeerEntity::column<"user_id">("peer").to_expr() == ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid)).and_where(entities::VpnPeerEntity::column<"peer_type">("peer").to_expr() == "windows").and_where(entities::VpnPeerEntity::column<"client_managed">("peer").to_expr() == true).and_where(entities::VpnPeerEntity::column<"status">("peer").to_expr() == "active").and_where(entities::VpnNetworkEntity::column<"deleted_at">("network").is_null());
    return queryBuilder;
}

template <typename Row>
void requireUsableConfig(const Row& config) {
    if (!config) {
        service::common::fail(kNotFoundErrorCode, "Windows VPN 配置不存在或不属于当前用户", 404);
    }
    if (!service::common::wireguard::validManagedKey(config->template get<"hub_public_key">()) || config->template get<"hub_endpoint">().empty()) {
        service::common::fail(kRuntimeUnavailableErrorCode, "VPN Hub 尚未配置完成", 503);
    }
}

} // namespace

ruvia::task<std::string> VpnDesktopConfigService::devices(service::middleware::RequestContext& c) {
    ruvia::db_query routeQuery;
    const std::array routeOrder{
        entities::VpnRouteEntity::column<"virtual_cidr">("route").asc()
    };
    routeQuery
        .select(ruvia::pg_expr::jsonb_agg(entities::VpnRouteEntity::column<"virtual_cidr">("route").to_expr(), routeOrder))
        .from(entities::VpnRouteEntity::table_name(), "route")
        .where(entities::VpnRouteEntity::column<"edge_peer_id">("route") == entities::VpnPeerEntity::column<"id">("peer"))
        .and_where(entities::VpnRouteEntity::column<"network_id">("route") == entities::VpnNetworkEntity::column<"id">("network"))
        .and_where(entities::VpnRouteEntity::column<"enabled">("route").to_expr() == ruvia::db_expr::value(true))
        .and_where(entities::VpnRouteEntity::column<"status">("route") == "active");
    const auto emptyRoutes = ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    auto queryBuilder = db(c).repository<service::edge_node::entities::EdgeNodeEntity>().query_builder("edge");
    queryBuilder.select({ { "document", ruvia::pg_expr::jsonb_build_object({ jsonKey("id"), service::edge_node::entities::EdgeNodeEntity::column<"id">("edge").to_expr(), jsonKey("name"), ruvia::db_expr::coalesce({ service::edge_node::entities::EdgeNodeEntity::column<"name">("edge").to_expr(), ruvia::db_expr::value("") }), jsonKey("imei"), service::edge_node::entities::EdgeNodeEntity::column<"imei">("edge").to_expr(), jsonKey("virtualCidrs"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(routeQuery), emptyRoutes }), jsonKey("assignedIpv4"), ruvia::db_expr::call("host", { entities::VpnPeerEntity::column<"assigned_ipv4">("peer").to_expr() }) }) }, { "edge_node_id", service::edge_node::entities::EdgeNodeEntity::column<"id">("edge").to_expr().cast(ruvia::db_data_type::text) } }).join<entities::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", entities::VpnPeerEntity::column<"edge_node_id">("peer") == service::edge_node::entities::EdgeNodeEntity::column<"id">("edge")).join<entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", entities::VpnNetworkEntity::column<"id">("network") == entities::VpnPeerEntity::column<"network_id">("peer")).where(entities::VpnPeerEntity::column<"peer_type">("peer").to_expr() == "edge").and_where(entities::VpnPeerEntity::column<"status">("peer").to_expr() == "active").and_where(service::edge_node::entities::EdgeNodeEntity::column<"enrollment_status">("edge").to_expr() == "approved").and_where(entities::VpnNetworkEntity::column<"name">("network").to_expr() == service::message::vpn::kDefaultNetworkName).and_where(entities::VpnNetworkEntity::column<"status">("network").to_expr() == "enabled").and_where(entities::VpnNetworkEntity::column<"deleted_at">("network").is_null());
    if (!actor.superadmin) {
        const auto netOwner = entities::VpnNetworkEntity::column<"created_by">("network").to_expr() == ruvia::db_expr::value(actor.userId).cast(ruvia::db_data_type::uuid);
        const auto netGrant = ruvia::db_expr::binary(entities::VpnNetworkEntity::column<"id">("network").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "vpn_network", "control")))
                                  .is_true();
        const auto edgeOwner = service::edge_node::entities::EdgeNodeEntity::column<"approved_by">("edge").to_expr() == ruvia::db_expr::value(actor.userId).cast(ruvia::db_data_type::uuid);
        const auto edgeGrant = ruvia::db_expr::binary(service::edge_node::entities::EdgeNodeEntity::column<"id">("edge").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read")))
                                   .is_true();
        queryBuilder.and_where(((netOwner || netGrant) || edgeOwner) || edgeGrant);
    }
    queryBuilder.order_by(ruvia::db_expr::coalesce({ service::edge_node::entities::EdgeNodeEntity::column<"name">("edge").to_expr(), ruvia::db_expr::value("") })).add_order_by(service::edge_node::entities::EdgeNodeEntity::column<"id">("edge").asc());
    const auto rows = co_await queryBuilder.get_many<entities::DesktopDevice>();
    std::vector<std::optional<std::string>> sessions;
    if (!rows.empty()) {
        std::vector<std::string> sessionKeys;
        sessionKeys.reserve(rows.size());
        std::vector<std::string_view> keyViews;
        keyViews.reserve(rows.size());
        for (const auto& row : rows) {
            sessionKeys.push_back(service::message::edge::sessionKey(row.get<"edge_node_id">()));
            keyViews.push_back(sessionKeys.back());
        }
        sessions = co_await redis(c).mget(std::span<const std::string_view>(keyViews));
    }
    std::string result{ "[" };
    for (std::size_t index = 0; index < rows.size(); ++index) {
        if (index) {
            result += ',';
        }
        const bool online = index < sessions.size() && sessions[index].has_value();
        const std::string_view device = rows[index].get<"document">();
        result += online ? "{\"online\":true," : "{\"online\":false,";
        result += device.substr(1);
    }
    result += ']';
    co_return result;
}

ruvia::task<void> VpnDesktopConfigService::requireReady(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = desktopPeerQuery(c, id);
    requireUsableConfig(co_await queryBuilder.get_first<entities::DesktopPeerAccess>());
}

ruvia::task<VpnDesktopConfigService::Config> VpnDesktopConfigService::config(service::middleware::RequestContext& c, std::string_view id) {
    auto queryBuilder = desktopPeerQuery(c, id);
    ruvia::db_query selectionQuery;
    const std::array selectionOrder{
        entities::VpnPeerEdgeSelectionEntity::column<"edge_node_id">("selection").asc()
    };
    selectionQuery
        .select(ruvia::pg_expr::jsonb_agg(entities::VpnPeerEdgeSelectionEntity::column<"edge_node_id">("selection").to_expr(), selectionOrder))
        .from(entities::VpnPeerEdgeSelectionEntity::table_name(), "selection")
        .where(entities::VpnPeerEdgeSelectionEntity::column<"peer_id">("selection") == entities::VpnPeerEntity::column<"id">("peer"));

    constexpr std::string_view kAllowedRouteColumn = "route";
    ruvia::db_query routeAccess;
    routeAccess
        .select(entities::VpnEffectiveRouteAccessEntity::column<"virtual_cidr">("access").as(kAllowedRouteColumn))
        .from(entities::VpnEffectiveRouteAccessEntity::table_name(), "access")
        .where(entities::VpnEffectiveRouteAccessEntity::column<"peer_id">("access") == entities::VpnPeerEntity::column<"id">("peer"));
    ruvia::db_query edgeAccess;
    edgeAccess
        .select(entities::VpnEffectiveEdgeAccessEntity::column<"edge_address">("access").to_expr().concat(ruvia::db_expr::value("/32").cast(ruvia::db_data_type::text)))
        .from(entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
        .where(entities::VpnEffectiveEdgeAccessEntity::column<"peer_id">("access") == entities::VpnPeerEntity::column<"id">("peer"));
    ruvia::db_query hubAccess;
    hubAccess
        .select(ruvia::db_expr::value(service::message::vpn::kHubRoute).cast(ruvia::db_data_type::text))
        .from(entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
        .where(entities::VpnEffectiveEdgeAccessEntity::column<"peer_id">("access") == entities::VpnPeerEntity::column<"id">("peer"));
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
        entities::VpnEffectiveEdgeAccessEntity::column<"edge_address">("access").asc()
    };
    edgeAddressQuery
        .select(ruvia::pg_expr::jsonb_agg(entities::VpnEffectiveEdgeAccessEntity::column<"edge_address">("access").to_expr(), edgeAddressOrder))
        .from(entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
        .where(entities::VpnEffectiveEdgeAccessEntity::column<"peer_id">("access") == entities::VpnPeerEntity::column<"id">("peer"));

    const auto emptyRoutes = ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
    const auto networkEnabled = entities::VpnNetworkEntity::column<"status">("network").to_expr() == "enabled";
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
    queryBuilder.add_select({ { "document", ruvia::pg_expr::jsonb_build_object({ jsonKey("peerId"), entities::VpnPeerEntity::column<"id">("peer").to_expr(), jsonKey("name"), entities::VpnPeerEntity::column<"name">("peer").to_expr(), jsonKey("publicKey"), entities::VpnPeerEntity::column<"public_key">("peer").to_expr(), jsonKey("networkEnabled"), networkEnabled, jsonKey("assignedIpv4"), ruvia::db_expr::call("host", { entities::VpnPeerEntity::column<"assigned_ipv4">("peer").to_expr() }), jsonKey("hubPublicKey"), entities::VpnNetworkEntity::column<"hub_public_key">("network").to_expr(), jsonKey("hubEndpoint"), entities::VpnNetworkEntity::column<"hub_endpoint">("network").to_expr(), jsonKey("hubListenPort"), entities::VpnNetworkEntity::column<"hub_listen_port">("network").to_expr(), jsonKey("mtu"), ruvia::db_expr::value(1280).cast(ruvia::db_data_type::integer), jsonKey("persistentKeepalive"), ruvia::db_expr::value(30).cast(ruvia::db_data_type::integer), jsonKey("configRevision"), entities::VpnPeerEntity::column<"config_revision">("peer").to_expr(), jsonKey("edgeNodeIds"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(selectionQuery), emptyRoutes }), jsonKey("allowedRoutes"), allowedRoutes, jsonKey("edgeAddresses"), edgeAddresses }) } });
    auto config = co_await queryBuilder.get_first<entities::DesktopPeerConfig>();
    requireUsableConfig(config);
    co_return Config{ std::move(*config).take<"document">(), std::move(*config).take<"network_id">() };
}

} // namespace service::vpn
