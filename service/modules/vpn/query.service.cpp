#include <ruvia/db_repository.h>

#include "service/common/http/http.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/vpn/query.internal.h"
#include "service/modules/vpn/vpn.error.h"
#include "service/modules/vpn/vpn.tables.entity.h"

namespace service::vpn {

namespace {
ruvia::task<bool> canAccessNetwork(service::middleware::RequestContext& c, const service::auth::AclActor& actor, std::string_view networkId, std::string_view requiredAction) {
    using Network = entities::VpnNetworkEntity;
    if (actor.superadmin || co_await service::auth::ResourceAcl::hasAccess(c, actor, "vpn_network", networkId, requiredAction)) {
        co_return true;
    }
    auto networkBuilder = db(c).repository<Network>().query_builder();
    networkBuilder.where(Network::column<"id">() == networkId)
        .and_where(Network::column<"deleted_at">().is_null())
        .and_where(Network::column<"created_by">() == actor.userId);
    co_return co_await networkBuilder.get_exists();
}
} // namespace

ruvia::db_expr jsonKey(std::string_view key) {
    return ruvia::db_expr::value(key).cast(ruvia::db_data_type::text);
}

ruvia::model_array<ruvia::json_value> jsonObjectList(std::vector<std::string> objects) {
    ruvia::model_array<ruvia::json_value> result;
    result.reserve(objects.size());
    for (auto& object : objects) {
        result.push_back(ruvia::json_value::parse(std::move(object)).value());
    }
    return result;
}

ruvia::db_predicate vpnReadScope(const service::auth::AclActor& actor, const ruvia::db_expr& networkIdExpr, const ruvia::db_expr& edgeNodeIdExpr) {
    using Network = entities::VpnNetworkEntity;
    using Edge = service::edge_node::entities::EdgeNodeEntity;

    ruvia::db_query ownedNetworks;
    ownedNetworks.select(ruvia::db_expr::column(Network::column_name<"id">()).cast(ruvia::db_data_type::text))
        .from(Network::table_name())
        .where(ruvia::db_expr::column(Network::column_name<"created_by">()) == ruvia::db_expr::value(actor.userId).cast(ruvia::db_data_type::uuid))
        .and_where(ruvia::db_expr::column(Network::column_name<"deleted_at">()).is_null());

    ruvia::db_query ownedEdges;
    ownedEdges.select(ruvia::db_expr::column(Edge::column_name<"id">()).cast(ruvia::db_data_type::text))
        .from(Edge::table_name())
        .where(ruvia::db_expr::column(Edge::column_name<"approved_by">()) == ruvia::db_expr::value(actor.userId).cast(ruvia::db_data_type::uuid));

    const auto netGrant = ruvia::db_expr::binary(
                              ruvia::db_expr(networkIdExpr).cast(ruvia::db_data_type::text),
                              ruvia::db_binary_operator::in,
                              ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "vpn_network", "read"))
    )
                              .is_true();
    const auto netOwner = ruvia::db_expr::binary(
                              ruvia::db_expr(networkIdExpr).cast(ruvia::db_data_type::text),
                              ruvia::db_binary_operator::in,
                              ruvia::db_expr::subquery(ownedNetworks)
    )
                              .is_true();
    const auto edgeGrant = ruvia::db_expr::binary(
                               ruvia::db_expr(edgeNodeIdExpr).cast(ruvia::db_data_type::text),
                               ruvia::db_binary_operator::in,
                               ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))
    )
                               .is_true();
    const auto edgeOwner = ruvia::db_expr::binary(
                               ruvia::db_expr(edgeNodeIdExpr).cast(ruvia::db_data_type::text),
                               ruvia::db_binary_operator::in,
                               ruvia::db_expr::subquery(ownedEdges)
    )
                               .is_true();
    return ((netGrant || netOwner) || edgeGrant) || edgeOwner;
}

ruvia::task<void> requireNetworkAccess(service::middleware::RequestContext& c, std::string_view networkId, std::string_view requiredAction) {
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!co_await canAccessNetwork(c, actor, networkId, requiredAction)) {
        service::common::fail(kPermissionDeniedErrorCode, "没有该 VPN 网络操作权限", 403);
    }
}

ruvia::task<void> requireDesktopSelectionAccess(service::middleware::RequestContext& c, std::string_view networkId, const std::vector<std::string>& edgeNodeIds) {
    using Edge = service::edge_node::entities::EdgeNodeEntity;
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (co_await canAccessNetwork(c, actor, networkId, "control")) {
        co_return;
    }
    const auto edgeAccess = (Edge::column<"approved_by">("edge").to_expr() == ruvia::db_expr::value(actor.userId).cast(ruvia::db_data_type::uuid)) || ruvia::db_expr::binary(Edge::column<"id">("edge").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))).is_true();
    auto edges = db(c).repository<Edge>().query_builder("edge");
    edges.where(edgeAccess);
    if (edgeNodeIds.empty()) {
        if (!co_await edges.get_exists()) {
            service::common::fail(kPermissionDeniedErrorCode, "没有可用的桌面 VPN 权限", 403);
        }
        co_return;
    }
    edges.and_where(Edge::column<"id">("edge").in(edgeNodeIds));
    if (co_await edges.get_count() != edgeNodeIds.size()) {
        service::common::fail(kPermissionDeniedErrorCode, "包含无权访问的 Edge 节点", 403);
    }
}

} // namespace service::vpn
