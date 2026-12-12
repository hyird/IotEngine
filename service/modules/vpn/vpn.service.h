#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/one_shot.h>
#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_edge.h"
#include "service/common/message_rpc.h"
#include "service/common/message_vpn.h"
#include "service/common/uuid.h"
#include "service/common/wireguard.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.error.h"
#include "service/modules/vpn/vpn.types.h"
#include "service/utils/json.h"
#include "service/utils/network.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::vpn {

using service::message::vpn::kDefaultNetworkId;
using service::message::vpn::kDefaultNetworkName;
inline constexpr std::string_view kDefaultOverlayCidr{ "100.96.0.0/16" };

namespace detail {

inline std::string jsonArray(const std::vector<std::string>& values) {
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

inline ruvia::db_expr jsonKey(std::string_view key) {
    return ruvia::db_expr::value(key).cast(ruvia::db_data_type::text);
}

template <typename Db>
ruvia::task<void> validateSelectedEdges(Db& db, std::string_view networkId, const std::vector<std::string>& ids) {
    if (ids.empty()) {
        co_return;
    }
    using Op = ruvia::db_binary_operator;
    std::vector<ruvia::db_expr> selectedIds;
    selectedIds.reserve(ids.size());
    for (const auto& id : ids) {
        selectedIds.push_back(ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
    }
    auto queryBuilder = db.template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder("edge");
    queryBuilder.select({ { "id", ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"id">()) } }).distinct().template join<service::vpn::entities::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()) == ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"id">())).template join<service::vpn::entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"id">()) == ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"network_id">())).where(ruvia::db_expr::binary(ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"id">()), Op::in, ruvia::db_expr::list(selectedIds)).is_true()).and_where(ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"enrollment_status">()) == "approved").and_where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()) == "edge").and_where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"status">()) == "active").and_where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"network_id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"status">()) == "enabled").and_where(ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null());
    const auto rows = co_await queryBuilder.get_raw_many();
    if (rows.size() != ids.size()) {
        service::common::fail(21001, "所选 Edge 节点尚未批准或没有可用的 VPN 网络", 400);
    }
}

inline std::string_view rowValue(const auto& row, std::size_t index) {
    return row[index].template as<std::string_view>().value_or(std::string_view{});
}

} // namespace detail

class VpnService final {
  public:
    static VpnService& instance() {
        static thread_local VpnService value;
        return value;
    }

    template <typename Context>
    ruvia::task<std::string> networks(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string_view> keyword, std::optional<std::string_view> status) {
        using Op = ruvia::db_binary_operator;
        page = std::max<std::int64_t>(1, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
        if (page - 1 > std::numeric_limits<std::int64_t>::max() / pageSize) {
            service::common::fail(21001, "分页超出允许范围", 400);
        }
        const auto defaultNetworkId = co_await ensureDefaultNetwork(c);
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        auto networkScopePredicate = [&] {
            const auto ownerMatch = ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"created_by">()) == ruvia::db_expr::value(actor.userId).cast(ruvia::db_data_type::uuid);
            const auto grantMatch = ruvia::db_expr::binary(
                                        ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"id">()).cast(ruvia::db_data_type::text),
                                        Op::in,
                                        ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "vpn_network", "read"))
            )
                                        .is_true();
            return ownerMatch || grantMatch;
        };
        auto countBuilder = db(c).template repository<service::vpn::entities::VpnNetworkEntity>().query_builder("n");
        countBuilder.select({ { "value0", ruvia::db_expr::count() } }).where(ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"id">()) == ruvia::db_expr::value(defaultNetworkId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null());
        if (!actor.superadmin) {
            countBuilder.and_where(networkScopePredicate());
        }
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + std::string(*keyword) + "%";
            countBuilder.and_where(ruvia::pg_expr::ilike(ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"name">()), pattern));
        }
        if (status && !status->empty()) {
            countBuilder.and_where(ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"status">()) == ruvia::db_expr::value(*status));
        }
        const auto countRows = co_await countBuilder.get_raw_many();
        const auto total = countRows.front()[0].template as<std::int64_t>().value_or(0);
        ruvia::db_query peerCount;
        peerCount.select(ruvia::db_expr::count())
            .from(service::vpn::entities::VpnPeerEntity::table_name(), "p")
            .where(ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"network_id">()) == ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"id">()))
            .and_where(ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"status">()) != "revoked");
        ruvia::db_query routeCount;
        routeCount.select(ruvia::db_expr::count())
            .from(service::vpn::entities::VpnRouteEntity::table_name(), "r")
            .where(ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"network_id">()) == ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"id">()))
            .and_where(ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"enabled">()) == true);
        auto listQueryBuilder = db(c).template repository<service::vpn::entities::VpnNetworkEntity>().query_builder("n");
        listQueryBuilder.select({ { "id", ruvia::pg_expr::jsonb_build_object({ detail::jsonKey("id"), ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"id">()), detail::jsonKey("name"), ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"name">()), detail::jsonKey("overlayCidr"), ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">()), detail::jsonKey("hubPublicKey"), ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"hub_public_key">()), detail::jsonKey("hubEndpoint"), ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"hub_endpoint">()), detail::jsonKey("hubListenPort"), ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"hub_listen_port">()), detail::jsonKey("status"), ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"status">()), detail::jsonKey("peerCount"), ruvia::db_expr::subquery(peerCount), detail::jsonKey("routeCount"), ruvia::db_expr::subquery(routeCount), detail::jsonKey("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"created_at">()) }), detail::jsonKey("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"updated_at">()) }) }) } }).where(ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"id">()) == ruvia::db_expr::value(defaultNetworkId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null());
        if (!actor.superadmin) {
            listQueryBuilder.and_where(networkScopePredicate());
        }
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + std::string(*keyword) + "%";
            listQueryBuilder.and_where(ruvia::pg_expr::ilike(ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"name">()), pattern));
        }
        if (status && !status->empty()) {
            listQueryBuilder.and_where(ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"status">()) == ruvia::db_expr::value(*status));
        }
        listQueryBuilder.order_by(ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"created_at">()), ruvia::order_direction::desc).add_order_by(ruvia::db_expr::table_column("n", service::vpn::entities::VpnNetworkEntity::column_name<"id">()), ruvia::order_direction::desc).limit(static_cast<std::uint64_t>(pageSize)).offset(static_cast<std::uint64_t>((page - 1) * pageSize));
        const auto rows = co_await listQueryBuilder.get_raw_many();
        std::string list{ "[" };
        for (std::size_t index = 0; index < rows.size(); ++index) {
            if (index != 0) {
                list.push_back(',');
            }
            list += detail::rowValue(rows[index], 0);
        }
        list.push_back(']');
        co_return "{\"list\":" + list + ",\"total\":" + std::to_string(total) +
            ",\"page\":" + std::to_string(page) + ",\"pageSize\":" +
            std::to_string(pageSize) + ",\"totalPages\":" +
            std::to_string(total == 0 ? 0 : (total + pageSize - 1) / pageSize) + "}";
    }

    template <typename Context>
    ruvia::task<std::string> routes(Context& c, std::optional<std::string_view> networkId, std::optional<std::string_view> edgeNodeId = std::nullopt) {
        auto queryBuilder = db(c).template repository<service::vpn::entities::VpnRouteEntity>().query_builder("r");
        queryBuilder.select({ { "id", ruvia::pg_expr::jsonb_build_object({ detail::jsonKey("id"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"id">()), detail::jsonKey("networkId"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"network_id">()), detail::jsonKey("edgePeerId"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"edge_peer_id">()), detail::jsonKey("edgeNodeId"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()), detail::jsonKey("lanInterface"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"lan_interface">()), detail::jsonKey("targetCidr"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"target_cidr">()), detail::jsonKey("virtualCidr"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">()), detail::jsonKey("mode"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"mode">()), detail::jsonKey("natMode"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"nat_mode">()), detail::jsonKey("status"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"status">()), detail::jsonKey("enabled"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"enabled">()), detail::jsonKey("lastError"), ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"last_error">()), detail::jsonKey("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"created_at">()) }), detail::jsonKey("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"updated_at">()) }) }) } }).template join<service::vpn::entities::VpnPeerEntity>(ruvia::db_join_type::inner, "p", ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"edge_peer_id">()));
        if (networkId && !networkId->empty()) {
            requireUuid(*networkId, "VPN 网络 ID 无效");
            queryBuilder.where(ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"network_id">()) == ruvia::db_expr::value(*networkId).cast(ruvia::db_data_type::uuid));
        }
        if (edgeNodeId && !edgeNodeId->empty()) {
            requireUuid(*edgeNodeId, "Edge 节点 ID 无效");
            queryBuilder.and_where(ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()) == ruvia::db_expr::value(*edgeNodeId).cast(ruvia::db_data_type::uuid));
        }
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        applyVpnReadScope(
            queryBuilder,
            actor,
            ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"network_id">()),
            ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">())
        );
        queryBuilder.order_by(ruvia::db_expr::table_column("r", service::vpn::entities::VpnRouteEntity::column_name<"created_at">()), ruvia::order_direction::desc).limit(1000);
        const auto rows = co_await queryBuilder.get_raw_many();
        std::string result{ "[" };
        for (std::size_t index = 0; index < rows.size(); ++index) {
            if (index != 0) {
                result.push_back(',');
            }
            result += detail::rowValue(rows[index], 0);
        }
        result.push_back(']');
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> updateRoute(Context& c, std::string_view id, const VpnRoutePatchBody& payload) {
        requireUuid(id, "VPN 路由 ID 无效");
        {
            auto preBuilder = db(c).template repository<service::vpn::entities::VpnRouteEntity>().query_builder();
            preBuilder.select({ { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) } })
                .where(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
                .limit(1);
            const auto preRows = co_await preBuilder.get_raw_many();
            if (preRows.empty()) {
                service::common::fail(21004, "VPN 路由不存在", 404);
            }
            co_await requireNetworkAccess(c, detail::rowValue(preRows.front(), 0), "write");
        }
        const auto edgePeerId = co_await db(c, "coordination").in_transaction([id, &payload](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
            auto currentBuilder = transaction.template repository<service::vpn::entities::VpnRouteEntity>().query_builder();
            currentBuilder.select({ { "edge_peer_id", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"edge_peer_id">()) }, { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"network_id">()) }, { "lan_interface", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"lan_interface">()) }, { "target_cidr", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"target_cidr">()) }, { "virtual_cidr", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">()) }, { "mode", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"mode">()) }, { "enabled", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"enabled">()) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
            const auto rows = co_await currentBuilder.get_raw_many();
            if (rows.empty()) {
                service::common::fail(21004, "VPN 路由不存在", 404);
            }
            const auto currentInterface = detail::rowValue(rows.front(), 2);
            const auto currentTarget = detail::rowValue(rows.front(), 3);
            const auto currentVirtual = detail::rowValue(rows.front(), 4);
            const auto currentMode = detail::rowValue(rows.front(), 5);
            const auto currentEnabled = rows.front()[6].template as<bool>().value_or(false);
            const auto requestedTarget = optionalVpnText(payload.get<"targetCidr">());
            const auto requestedInterface = optionalVpnText(payload.get<"lanInterface">());
            const auto requestedMode = optionalVpnText(payload.get<"mode">());
            const auto& requestedEnabled = payload.get<"enabled">();
            if ((requestedTarget && *requestedTarget != currentTarget) ||
                (requestedInterface && *requestedInterface != currentInterface) ||
                (requestedMode && *requestedMode != currentMode) ||
                (requestedEnabled && *requestedEnabled != currentEnabled)) {
                service::common::fail(21003, "VPN 映射中只有虚拟网段可以修改", 409);
            }
            const auto targetText = currentTarget;
            const auto virtualText = optionalVpnText(payload.get<"virtualCidr">()).value_or(std::string(currentVirtual));
            const auto target = service::utils::network::parseCidr(targetText, 1, 30);
            const auto virtualNetwork = service::utils::network::parseCidr(virtualText, 1, 30);
            if (!target || !virtualNetwork || target->prefix != virtualNetwork->prefix ||
                !service::utils::network::isPrivateIpv4(*target) || !service::message::vpn::kVirtualLanPool.contains(virtualNetwork->network) ||
                !service::message::vpn::kVirtualLanPool.contains(virtualNetwork->network + virtualNetwork->size() - 1U) ||
                virtualNetwork->overlaps(*target)) {
                service::common::fail(21001, "VPN 路由 CIDR 无效或不是等长私网映射", 400);
            }
            if (currentMode != "nat" || !currentEnabled) {
                service::common::fail(21003, "VPN 自动映射只能保持启用的 NAT 模式", 409);
            }
            auto conflictsQueryBuilder = transaction.template repository<service::vpn::entities::VpnRouteEntity>().query_builder();
            conflictsQueryBuilder.select({ { "target_cidr", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"target_cidr">()) }, { "virtual_cidr", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">()) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"id">()) != ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
            const auto conflicts = co_await conflictsQueryBuilder.get_raw_many();
            for (const auto& row : conflicts) {
                const auto otherTarget = service::utils::network::parseCidr(detail::rowValue(row, 0), 1, 30);
                const auto otherVirtual = service::utils::network::parseCidr(detail::rowValue(row, 1), 1, 30);
                if ((otherTarget && virtualNetwork->overlaps(*otherTarget)) ||
                    (otherVirtual && virtualNetwork->overlaps(*otherVirtual))) {
                    service::common::fail(21002, "虚拟网段与全局已有网段重叠", 409);
                }
            }
            const auto virtualCidr = virtualNetwork->text();
            auto updateBuilder = transaction.template repository<service::vpn::entities::VpnRouteEntity>().update_builder();
            updateBuilder.set(service::vpn::entities::VpnRouteEntity::column<"virtual_cidr">().set(virtualCidr)).set(service::vpn::entities::VpnRouteEntity::column<"last_error">().set("")).set(service::vpn::entities::VpnRouteEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
            const auto updated = co_await updateBuilder.execute();
            if (updated.affected_rows() == 0) {
                service::common::fail(21004, "VPN 路由不存在", 404);
            }
            co_return rows.front()[0].template as<std::string>().value_or(std::string{});
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await audit(c, c.userId, "vpn.route.update", "vpn_route", id, "success", "{}");
        co_await queueEdgeConfig(c, edgePeerId);
        (void)co_await reconcileHub(c);
    }

    template <typename Context>
    ruvia::task<std::string> peers(Context& c, std::optional<std::string_view> networkId, std::optional<std::string_view> edgeNodeId = std::nullopt) {
        auto queryBuilder = db(c).template repository<service::vpn::entities::VpnPeerEntity>().query_builder("p");
        queryBuilder.select({ { "id", ruvia::pg_expr::jsonb_build_object({ detail::jsonKey("id"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"id">()), detail::jsonKey("networkId"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"network_id">()), detail::jsonKey("peerType"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()), detail::jsonKey("edgeNodeId"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()), detail::jsonKey("userId"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"user_id">()), detail::jsonKey("name"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"name">()), detail::jsonKey("publicKey"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"public_key">()), detail::jsonKey("assignedIpv4"), ruvia::db_expr::call("host", { ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">()) }), detail::jsonKey("allowedRoutes"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"allowed_routes">()), detail::jsonKey("status"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"status">()), detail::jsonKey("configRevision"), ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"config_revision">()), detail::jsonKey("lastHandshakeAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"last_handshake_at">()) }), detail::jsonKey("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"created_at">()) }) }) } });
        if (networkId && !networkId->empty()) {
            requireUuid(*networkId, "VPN 网络 ID 无效");
            queryBuilder.where(ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"network_id">()) == ruvia::db_expr::value(*networkId).cast(ruvia::db_data_type::uuid));
        }
        if (edgeNodeId && !edgeNodeId->empty()) {
            requireUuid(*edgeNodeId, "Edge 节点 ID 无效");
            queryBuilder.and_where(ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()) == ruvia::db_expr::value(*edgeNodeId).cast(ruvia::db_data_type::uuid));
        }
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        applyVpnReadScope(
            queryBuilder,
            actor,
            ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"network_id">()),
            ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">())
        );
        queryBuilder.order_by(ruvia::db_expr::table_column("p", service::vpn::entities::VpnPeerEntity::column_name<"created_at">()), ruvia::order_direction::desc).limit(1000);
        const auto rows = co_await queryBuilder.get_raw_many();
        std::string result{ "[" };
        for (std::size_t index = 0; index < rows.size(); ++index) {
            if (index != 0) {
                result.push_back(',');
            }
            result += detail::rowValue(rows[index], 0);
        }
        result.push_back(']');
        co_return result;
    }

    template <typename Context>
    ruvia::task<std::string> createPeer(Context& c, const VpnPeerBody& payload) {
        const auto defaultNetworkId = co_await ensureDefaultNetwork(c);
        const auto requestedNetworkId = optionalVpnText(payload.get<"networkId">());
        if (requestedNetworkId && !ruvia::uuid::try_parse(*requestedNetworkId)) {
            service::common::fail(21001, "VPN 网络 ID 无效", 400);
        }
        if (requestedNetworkId && *requestedNetworkId != defaultNetworkId) {
            service::common::fail(21003, "VPN 仅使用默认 iot-server 网络", 409);
        }
        const auto networkId = defaultNetworkId;
        co_await requireNetworkAccess(c, networkId, "write");
        const std::string peerType(payload.get<"peerType">().view());
        if (peerType != "windows" && peerType != "edge") {
            service::common::fail(21001, "Peer 类型只支持 windows 或 edge", 400);
        }
        const std::string name(payload.get<"name">().view());
        auto publicKey = optionalVpnText(payload.get<"publicKey">()).value_or("");
        if (!publicKey.empty() && !service::common::wireguard::validManagedKey(publicKey)) {
            service::common::fail(21001, "WireGuard 公钥格式无效", 400);
        }
        std::string edgeNodeId;
        std::string userId = c.userId;
        if (peerType == "edge") {
            edgeNodeId = optionalVpnText(payload.get<"edgeNodeId">()).value_or("");
            if (!ruvia::uuid::try_parse(edgeNodeId)) {
                service::common::fail(21001, "Edge 节点 ID 无效", 400);
            }
        } else if (publicKey.empty()) {
            service::common::fail(21001, "Windows Peer 必须提供公钥", 400);
        }
        using Op = ruvia::db_binary_operator;
        auto networkQueryBuilder = db(c).template repository<service::vpn::entities::VpnNetworkEntity>().query_builder();
        networkQueryBuilder.select({ { "overlay_cidr", ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">()) }, { "status", ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">()) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null());
        const auto networkRows = co_await networkQueryBuilder.get_raw_many();
        if (networkRows.empty()) {
            service::common::fail(21004, "VPN 网络不存在", 404);
        }
        if (detail::rowValue(networkRows.front(), 1) != "enabled") {
            service::common::fail(21003, "VPN 网络已停用", 409);
        }
        if (peerType == "edge") {
            const auto vpnCapability = ruvia::pg_expr::json_get_text(
                ruvia::pg_expr::json_get(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"capability">()), "vpn"),
                "publicKey"
            );
            auto edgeQueryBuilder = db(c).template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
            edgeQueryBuilder.select({ { "value0", ruvia::db_expr::coalesce({ vpnCapability, ruvia::db_expr::value("") }) }, { "approved_by", ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"approved_by">()).cast(ruvia::db_data_type::text) } }).where(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(edgeNodeId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"enrollment_status">()) == "approved");
            const auto edgeRows = co_await edgeQueryBuilder.get_raw_many();
            if (edgeRows.empty()) {
                service::common::fail(21004, "Edge 节点不存在或尚未批准", 404);
            }
            const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
            const auto approvedBy = detail::rowValue(edgeRows.front(), 1);
            if (!actor.superadmin && approvedBy != actor.userId &&
                !co_await service::auth::ResourceAcl::hasAccess(c, actor, "edge_node", edgeNodeId, "write")) {
                service::common::fail(kPermissionDeniedErrorCode, "没有该 Edge 节点的操作权限", 403);
            }
            const auto reportedKey = detail::rowValue(edgeRows.front(), 0);
            publicKey = service::common::wireguard::validManagedKey(reportedKey) ? std::string(reportedKey) : std::string{};
            userId.clear();
        }
        const auto overlay = service::utils::network::parseCidr(detail::rowValue(networkRows.front(), 0), 16, 30);
        if (!overlay) {
            service::common::fail(21006, "VPN 网络 Overlay 配置损坏", 500);
        }
        std::vector<std::string> allowedRoutes;
        if (const auto& routes = payload.get<"allowedRoutes">()) {
            for (const auto& route : *routes) {
                allowedRoutes.emplace_back(route.view());
            }
        }
        if (allowedRoutes.size() > 64) {
            service::common::fail(21001, "Peer 最多授权 64 条路由", 400);
        }
        co_await validateAllowedRoutes(c, networkId, allowedRoutes);
        const bool edge = peerType == "edge";
        const auto status = publicKey.empty() ? "pending" : "active";
        const auto allowedRoutesJson = detail::jsonArray(allowedRoutes);
        // Address allocation here and route mapping in the VPN feature both take
        // lock::kVpnAddressAllocation. The feature maps routes in its own transaction
        // on this Worker, so no transaction of this request may hold the lock while
        // the sync-edge-routes reply is awaited. An edge peer is mapped while its row
        // is revoked: neither Hub reconciliation nor an edge capability report installs
        // a revoked peer's key, so a failed mapping never exposes a half-created peer.
        // Serialize edge peer lookup/reuse/insert under kVpnAddressAllocation and touch
        // updated_at on reuse so staleEdgeBuilder cannot delete it before route sync.
        const auto expiredDesktopPeers = co_await findExpiredDesktopPeers(c, networkId);

        struct Allocation final {
            std::string id;
            bool reused;
        };

        auto [id, reused] = co_await db(c, "coordination").in_transaction([&c, &networkId, &peerType, &edgeNodeId, &userId, &name, &publicKey, &allowedRoutesJson, &overlay, &expiredDesktopPeers, edge, status](ruvia::db_transaction& transaction) -> ruvia::task<Allocation> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
            if (edge) {
                const auto revokedFirst = ruvia::db_expr::case_when(
                    { { ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()), Op::equal, ruvia::db_expr::value("revoked")),
                        ruvia::db_expr::value(1).cast(ruvia::db_data_type::integer) } },
                    ruvia::db_expr::value(0).cast(ruvia::db_data_type::integer)
                );
                auto existingQueryBuilder = transaction.template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
                existingQueryBuilder.select({ { "id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).cast(ruvia::db_data_type::text) }, { "status", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()) == ruvia::db_expr::value(edgeNodeId).cast(ruvia::db_data_type::uuid)).order_by(revokedFirst).add_order_by(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"created_at">()), ruvia::order_direction::desc).limit(1);
                const auto existing = co_await existingQueryBuilder.get_raw_many();
                if (!existing.empty()) {
                    if (detail::rowValue(existing.front(), 1) != "revoked") {
                        service::common::fail(21002, "该 Edge 节点已经加入 VPN 网络", 409);
                    }
                    std::string reusableEdgePeerId(detail::rowValue(existing.front(), 0));
                    auto touchBuilder = transaction.template repository<service::vpn::entities::VpnPeerEntity>().update_builder();
                    touchBuilder.set(service::vpn::entities::VpnPeerEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(reusableEdgePeerId).cast(ruvia::db_data_type::uuid));
                    (void)co_await touchBuilder.execute();
                    co_return Allocation{ std::move(reusableEdgePeerId), true };
                }
            }
            auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
            const auto assigned = co_await allocateAddressFromDb(transaction, networkId, *overlay, expiredDesktopPeers);
            const auto assignedText = service::utils::network::formatIpv4(*assigned);
            const std::array<std::string_view, 11> insertColumns{ service::vpn::entities::VpnPeerEntity::column_name<"id">(), service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), service::vpn::entities::VpnPeerEntity::column_name<"peer_type">(), service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">(), service::vpn::entities::VpnPeerEntity::column_name<"user_id">(), service::vpn::entities::VpnPeerEntity::column_name<"name">(), service::vpn::entities::VpnPeerEntity::column_name<"public_key">(), service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">(), service::vpn::entities::VpnPeerEntity::column_name<"allowed_routes">(), service::vpn::entities::VpnPeerEntity::column_name<"status">(), service::vpn::entities::VpnPeerEntity::column_name<"revoked_at">() };
            auto insertBuilder = transaction.template repository<service::vpn::entities::VpnPeerEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(peerType), ruvia::db_expr::null_if(ruvia::db_expr::value(edgeNodeId).cast(ruvia::db_data_type::text), ruvia::db_expr::value("").cast(ruvia::db_data_type::text)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::null_if(ruvia::db_expr::value(userId).cast(ruvia::db_data_type::text), ruvia::db_expr::value("").cast(ruvia::db_data_type::text)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(name), ruvia::db_expr::value(publicKey), ruvia::db_expr::value(assignedText).cast(ruvia::db_data_type::inet), ruvia::db_expr::value(allowedRoutesJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value(edge ? "revoked" : status), edge ? ruvia::db_expr::now() : ruvia::db_expr::null() });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
            co_return Allocation{ std::move(id), false };
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        if (edge) {
            std::exception_ptr failure;
            try {
                co_await syncEdgeRoutes(c, id, networkId, edgeNodeId);
            } catch (...) {
                failure = std::current_exception();
            }
            if (failure) {
                // Creation is all-or-nothing for the caller: drop the unmapped new
                // peer. A reused row simply stays revoked.
                if (!reused) {
                    co_await discardEdgePeer(c, id);
                }
                std::rethrow_exception(failure);
            }
            co_await db(c, "coordination").in_transaction([&name, &publicKey, &allowedRoutesJson, status, &id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
                co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
                auto reactivationBuilder = transaction.template repository<service::vpn::entities::VpnPeerEntity>().update_builder();
                reactivationBuilder.set(service::vpn::entities::VpnPeerEntity::column<"name">().set(name)).set(service::vpn::entities::VpnPeerEntity::column<"public_key">().set(publicKey)).set(service::vpn::entities::VpnPeerEntity::column<"allowed_routes">().set(ruvia::db_expr::value(allowedRoutesJson).cast(ruvia::db_data_type::jsonb))).set(service::vpn::entities::VpnPeerEntity::column<"status">().set(status)).set(service::vpn::entities::VpnPeerEntity::column<"revoked_at">().set_null()).set(service::vpn::entities::VpnPeerEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()) == "edge").and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()) == "revoked").returning({ { "id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) } });
                const auto reactivated = co_await reactivationBuilder.get_raw_many();
                if (reactivated.empty()) {
                    // A concurrent request for the same EdgeNode reactivated this row first.
                    service::common::fail(21002, "该 Edge 节点已经加入 VPN 网络", 409);
                }
            });
            co_await service::system::OutboxService::notifyCommitted(c);
        }
        co_await audit(c, c.userId, reused ? "vpn.peer.reactivate" : "vpn.peer.create", "vpn_peer", id, "success", "{}");
        if (peerType == "edge") {
            co_await queueEdgeConfig(c, id);
        }
        (void)co_await reconcileHub(c);
        co_return std::move(id);
    }

    template <typename Context>
    ruvia::task<void> revokePeer(Context& c, std::string_view id) {
        requireUuid(id, "VPN Peer ID 无效");
        {
            auto preBuilder = db(c).template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
            preBuilder.select({ { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) }, { "status", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()) } })
                .where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
                .limit(1);
            const auto preRows = co_await preBuilder.get_raw_many();
            if (preRows.empty() || detail::rowValue(preRows.front(), 1) == "revoked") {
                service::common::fail(21004, "VPN Peer 不存在或已撤销", 404);
            }
            co_await requireNetworkAccess(c, detail::rowValue(preRows.front(), 0), "manage");
        }
        auto updateBuilder = db(c).template repository<service::vpn::entities::VpnPeerEntity>().update_builder();
        updateBuilder.set(service::vpn::entities::VpnPeerEntity::column<"status">().set("revoked")).set(service::vpn::entities::VpnPeerEntity::column<"revoked_at">().set_now()).set(service::vpn::entities::VpnPeerEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()) != "revoked").returning({ { "public_key", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"public_key">()) }, { "edge_node_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()) } });
        const auto rows = co_await updateBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(21004, "VPN Peer 不存在或已撤销", 404);
        }
        co_await service::system::OutboxService::notifyCommitted(c);
        const std::string key(detail::rowValue(rows.front(), 0));
        // Format-only check: any key that may be on the Hub interface must be removable.
        if (service::common::wireguard::validKey(key)) {
            (void)co_await control(c, service::message::vpn::kRemovePeerOperation, key);
        }
        if (!rows.front()[1].is_null()) {
            co_await queueEdgeConfig(c, id);
        }
        co_await audit(c, c.userId, "vpn.peer.revoke", "vpn_peer", id, "success", "{}");
        (void)co_await reconcileHub(c);
    }

    template <typename Context>
    ruvia::task<void> syncPeer(Context& c, std::string_view id) {
        requireUuid(id, "VPN Peer ID 无效");
        auto currentBuilder = db(c).template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        currentBuilder.select({ { "edge_node_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()) }, { "peer_type", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()) }, { "status", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()) }, { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        const auto rows = co_await currentBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(21004, "VPN Peer 不存在", 404);
        }
        if (detail::rowValue(rows.front(), 1) != "edge") {
            service::common::fail(21001, "只有 Edge Peer 支持重新下发", 400);
        }
        if (detail::rowValue(rows.front(), 2) == "revoked") {
            service::common::fail(21003, "VPN Peer 已撤销", 409);
        }
        const auto edgeNodeId = rows.front()[0].template as<std::string>().value_or(std::string{});
        const auto networkId = detail::rowValue(rows.front(), 3);
        co_await requireNetworkAccess(c, networkId, "write");
        // The feature maps routes under lock::kVpnAddressAllocation in its own transaction.
        co_await syncEdgeRoutes(c, id, networkId, edgeNodeId);
        co_await queueEdgeConfig(c, id);
        (void)co_await reconcileHub(c);
    }

    template <typename Context>
    ruvia::task<std::string> desktopDevices(Context& c) {
        ruvia::db_query routeQuery;
        const std::array routeOrder{
            ruvia::db_order_term{ ruvia::db_expr::table_column("route", service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">()) }
        };
        routeQuery
            .select(ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("route", service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">()), routeOrder))
            .from(service::vpn::entities::VpnRouteEntity::table_name(), "route")
            .where(ruvia::db_expr::table_column("route", service::vpn::entities::VpnRouteEntity::column_name<"edge_peer_id">()) == ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"id">()))
            .and_where(ruvia::db_expr::table_column("route", service::vpn::entities::VpnRouteEntity::column_name<"network_id">()) == ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"id">()))
            .and_where(ruvia::db_expr::table_column("route", service::vpn::entities::VpnRouteEntity::column_name<"enabled">()) == ruvia::db_expr::value(true))
            .and_where(ruvia::db_expr::table_column("route", service::vpn::entities::VpnRouteEntity::column_name<"status">()) == ruvia::db_expr::value("active"));
        const auto emptyRoutes = ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        auto queryBuilder = db(c).template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder("edge");
        queryBuilder.select({ { "id", ruvia::pg_expr::jsonb_build_object({ detail::jsonKey("id"), ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"id">()), detail::jsonKey("name"), ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"name">()), ruvia::db_expr::value("") }), detail::jsonKey("imei"), ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"imei">()), detail::jsonKey("virtualCidrs"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(routeQuery), emptyRoutes }), detail::jsonKey("assignedIpv4"), ruvia::db_expr::call("host", { ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">()) }) }) }, { "value1", ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"id">()).cast(ruvia::db_data_type::text) } }).template join<service::vpn::entities::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()) == ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"id">())).template join<service::vpn::entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"id">()) == ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"network_id">())).where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()) == "edge").and_where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"status">()) == "active").and_where(ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"enrollment_status">()) == "approved").and_where(ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"name">()) == kDefaultNetworkName).and_where(ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"status">()) == "enabled").and_where(ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null());
        if (!actor.superadmin) {
            using Op = ruvia::db_binary_operator;
            const auto netOwner = ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"created_by">()) == ruvia::db_expr::value(actor.userId).cast(ruvia::db_data_type::uuid);
            const auto netGrant = ruvia::db_expr::binary(
                                      ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"id">()).cast(ruvia::db_data_type::text),
                                      Op::in,
                                      ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "vpn_network", "control"))
            )
                                      .is_true();
            const auto edgeOwner = ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"approved_by">()) == ruvia::db_expr::value(actor.userId).cast(ruvia::db_data_type::uuid);
            const auto edgeGrant = ruvia::db_expr::binary(
                                       ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"id">()).cast(ruvia::db_data_type::text),
                                       Op::in,
                                       ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))
            )
                                       .is_true();
            queryBuilder.and_where(((netOwner || netGrant) || edgeOwner) || edgeGrant);
        }
        queryBuilder.order_by(ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"name">()), ruvia::db_expr::value("") })).add_order_by(ruvia::db_expr::table_column("edge", service::edge_node::entities::EdgeNodeEntity::column_name<"id">()));
        const auto rows = co_await queryBuilder.get_raw_many();
        std::vector<std::optional<std::string>> sessions;
        if (!rows.empty()) {
            std::vector<std::string> sessionKeys;
            sessionKeys.reserve(rows.size());
            std::vector<std::string_view> keyViews;
            keyViews.reserve(rows.size());
            for (const auto& row : rows) {
                sessionKeys.push_back(service::message::edge::sessionKey(detail::rowValue(row, 1)));
                keyViews.push_back(sessionKeys.back());
            }
            sessions = co_await redis(c).mget(std::span<const std::string_view>(keyViews));
        }
        std::string result{ "[" };
        for (std::size_t index = 0; index < rows.size(); ++index) {
            if (index) {
                result += ',';
            }
            // Use the same live session source as EdgeService::fillNode. Database
            // telemetry timestamps do not represent the lifetime of a WebSocket.
            const bool online = index < sessions.size() && sessions[index].has_value();
            const auto device = detail::rowValue(rows[index], 0);
            result += online ? "{\"online\":true," : "{\"online\":false,";
            result += device.substr(1);
        }
        result += ']';
        co_return result;
    }

    template <typename Context>
    ruvia::task<std::string> desktopCreatePeer(Context& c, const VpnDesktopPeerBody& payload) {
        const std::string name(payload.get<"name">().view());
        const std::string publicKey(payload.get<"publicKey">().view());
        if (!service::common::wireguard::validManagedKey(publicKey)) {
            service::common::fail(21001, "WireGuard 公钥格式无效", 400);
        }
        const auto ids = normalizeVpnNodeIds(payload.get<"edgeNodeIds">());
        {
            auto preNetworkBuilder = db(c).template repository<service::vpn::entities::VpnNetworkEntity>().query_builder();
            preNetworkBuilder.select({ { "id", ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">()).cast(ruvia::db_data_type::text) } })
                .where(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"name">()) == kDefaultNetworkName)
                .and_where(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">()) == "enabled")
                .and_where(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null())
                .limit(1);
            const auto preNetworkRows = co_await preNetworkBuilder.get_raw_many();
            if (preNetworkRows.empty()) {
                service::common::fail(21004, "VPN 网络不存在或已停用", 404);
            }
            co_await requireDesktopSelectionAccess(c, detail::rowValue(preNetworkRows.front(), 0), ids);
        }
        const auto expiredDesktopPeers = co_await findExpiredDesktopPeers(c, std::nullopt);

        struct Enrollment final {
            std::string id;
            bool created;
        };

        const auto [id, created] = co_await db(c, "coordination").in_transaction([&c, &name, &publicKey, &ids, &expiredDesktopPeers](ruvia::db_transaction& tx) -> ruvia::task<Enrollment> {
            // Serialize allocation and the public-key retry lookup together. A lost POST
            // response can safely be retried with the locally persisted keypair.
            co_await ruvia::pg_transaction(tx).advisory_lock(service::message::lock::kVpnAddressAllocation);
            auto existingQueryBuilder = tx.template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
            existingQueryBuilder.select({ { "id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).cast(ruvia::db_data_type::text) }, { "user_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"user_id">()).cast(ruvia::db_data_type::text) }, { "status", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()) }, { "client_managed", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"client_managed">()) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"public_key">()) == publicKey).lock({ .mode_ = ruvia::db_row_lock::update });
            const auto existing = co_await existingQueryBuilder.get_raw_many();
            if (!existing.empty()) {
                const auto& row = existing.front();
                if (detail::rowValue(row, 1) != c.userId || !row[3].template as<bool>().value_or(false)) {
                    service::common::fail(21002, "该 WireGuard 公钥已经被使用", 409);
                }
                if (detail::rowValue(row, 2) == "revoked") {
                    service::common::fail(21009, "该 Windows VPN 注册已撤销", 410);
                }
                if (detail::rowValue(row, 2) != "active") {
                    service::common::fail(21002, "该 WireGuard 公钥已经被使用", 409);
                }
                const auto id = detail::rowValue(row, 0);
                // Refresh the grace timestamp before releasing the allocation lock so an
                // idempotent retry after 45s is not immediately reclaimed by reconcileHub.
                auto touchBuilder = tx.template repository<service::vpn::entities::VpnPeerEntity>().update_builder();
                touchBuilder.set(service::vpn::entities::VpnPeerEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
                (void)co_await touchBuilder.execute();
                // POST retries recover the original registration even if an Edge has
                // since been removed. Selection changes use the dedicated PATCH route.
                co_return Enrollment{ std::string(id), false };
            }
            auto networkQueryBuilder = tx.template repository<service::vpn::entities::VpnNetworkEntity>().query_builder();
            networkQueryBuilder.select({ { "id", ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">()).cast(ruvia::db_data_type::text) }, { "overlay_cidr", ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">()) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"name">()) == kDefaultNetworkName).and_where(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">()) == "enabled").and_where(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null()).lock({ .mode_ = ruvia::db_row_lock::share });
            const auto network = co_await networkQueryBuilder.get_raw_many();
            if (network.empty()) {
                service::common::fail(21004, "VPN 网络不存在或已停用", 404);
            }
            const std::string networkId(detail::rowValue(network.front(), 0));
            const auto overlay = service::utils::network::parseCidr(detail::rowValue(network.front(), 1), 16, 30);
            if (!overlay) {
                service::common::fail(21006, "VPN 网络 Overlay 配置损坏", 500);
            }
            co_await detail::validateSelectedEdges(tx, networkId, ids);
            auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
            const auto assigned = co_await allocateAddressFromDb(tx, networkId, *overlay, expiredDesktopPeers);
            if (!assigned) {
                service::common::fail(21002, "VPN 网络地址已用尽", 409);
            }
            const auto assignedText = service::utils::network::formatIpv4(*assigned);
            const std::array<std::string_view, 10> insertColumns{ service::vpn::entities::VpnPeerEntity::column_name<"id">(), service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), service::vpn::entities::VpnPeerEntity::column_name<"peer_type">(), service::vpn::entities::VpnPeerEntity::column_name<"user_id">(), service::vpn::entities::VpnPeerEntity::column_name<"name">(), service::vpn::entities::VpnPeerEntity::column_name<"public_key">(), service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">(), service::vpn::entities::VpnPeerEntity::column_name<"allowed_routes">(), service::vpn::entities::VpnPeerEntity::column_name<"status">(), service::vpn::entities::VpnPeerEntity::column_name<"client_managed">() };
            auto insertBuilder = tx.template repository<service::vpn::entities::VpnPeerEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value("windows"), ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(name), ruvia::db_expr::value(publicKey), ruvia::db_expr::value(assignedText).cast(ruvia::db_data_type::inet), ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value("active"), ruvia::db_expr::value(true) });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
            if (!ids.empty()) {
                const std::array<std::string_view, 2> selectionColumns{ service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"peer_id">(), service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"edge_node_id">() };
                auto selectionBuilder = tx.template repository<service::vpn::entities::VpnPeerEdgeSelectionEntity>().insert_builder();
                ruvia::db_values_builder selectionValues(selectionColumns);
                for (const auto& edge : ids) {
                    selectionValues.row({ ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(edge).cast(ruvia::db_data_type::uuid) });
                }
                selectionBuilder.insert_from(selectionColumns, selectionValues.query());
                (void)co_await selectionBuilder.execute();
            }
            co_return Enrollment{ std::move(id), true };
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        if (created) {
            co_await audit(c, c.userId, "vpn.desktop.enroll", "vpn_peer", id, "success", "{}");
        }
        (void)co_await reconcileHub(c);
        co_return co_await desktopPeerConfig(c, id);
    }

    template <typename Context>
    ruvia::task<std::string> desktopUpdatePeer(Context& c, std::string_view id, const VpnDesktopSelectionBody& payload) {
        requireUuid(id, "VPN Peer ID 无效");
        const auto ids = normalizeVpnNodeIds(payload.get<"edgeNodeIds">());
        {
            auto preParentBuilder = db(c).template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
            preParentBuilder.select({ { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) } })
                .where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
                .and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"user_id">()) == ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid))
                .and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()) == "windows")
                .and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"client_managed">()) == true)
                .and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()) == "active")
                .limit(1);
            const auto preRows = co_await preParentBuilder.get_raw_many();
            if (preRows.empty()) {
                service::common::fail(21004, "Windows VPN 配置不存在或不属于当前用户", 404);
            }
            co_await requireDesktopSelectionAccess(c, detail::rowValue(preRows.front(), 0), ids);
        }
        co_await db(c).in_transaction([&c, id, &ids](ruvia::db_transaction& tx) -> ruvia::task<void> {
            // Lock the parent before replacing children so concurrent PATCH requests
            // cannot merge two selections or race revocation.
            auto parentBuilder = tx.template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
            parentBuilder.select({ { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"user_id">()) == ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()) == "windows").and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"client_managed">()) == true).and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()) == "active").lock({ .mode_ = ruvia::db_row_lock::update });
            const auto rows = co_await parentBuilder.get_raw_many();
            if (rows.empty()) {
                service::common::fail(21004, "Windows VPN 配置不存在或不属于当前用户", 404);
            }
            co_await detail::validateSelectedEdges(tx, detail::rowValue(rows.front(), 0), ids);
            auto removalBuilder = tx.template repository<service::vpn::entities::VpnPeerEdgeSelectionEntity>().delete_builder();
            removalBuilder.where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"peer_id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
            (void)co_await removalBuilder.execute();
            if (!ids.empty()) {
                const std::array<std::string_view, 2> selectionColumns{ service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"peer_id">(), service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"edge_node_id">() };
                auto selectionBuilder = tx.template repository<service::vpn::entities::VpnPeerEdgeSelectionEntity>().insert_builder();
                ruvia::db_values_builder selectionValues(selectionColumns);
                for (const auto& edge : ids) {
                    selectionValues.row({ ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(edge).cast(ruvia::db_data_type::uuid) });
                }
                selectionBuilder.insert_from(selectionColumns, selectionValues.query());
                (void)co_await selectionBuilder.execute();
            }
            // Refresh updated_at so the following reconcileHub does not reclaim a peer
            // whose SSE lease just lapsed before this selection update.
            auto touchBuilder = tx.template repository<service::vpn::entities::VpnPeerEntity>().update_builder();
            touchBuilder.set(service::vpn::entities::VpnPeerEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
            (void)co_await touchBuilder.execute();
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        co_await audit(c, c.userId, "vpn.desktop.select", "vpn_peer", id, "success", "{}");
        (void)co_await reconcileHub(c);
        co_return co_await desktopPeerConfig(c, id);
    }

    template <typename Context>
    ruvia::task<std::string> desktopPeerConfig(Context& c, std::string_view id) {
        using Op = ruvia::db_binary_operator;
        requireUuid(id, "VPN Peer ID 无效");
        ruvia::db_query selectionQuery;
        const std::array selectionOrder{
            ruvia::db_order_term{ ruvia::db_expr::table_column("selection", service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"edge_node_id">()) }
        };
        selectionQuery
            .select(ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("selection", service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"edge_node_id">()), selectionOrder))
            .from(service::vpn::entities::VpnPeerEdgeSelectionEntity::table_name(), "selection")
            .where(ruvia::db_expr::table_column("selection", service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"peer_id">()) == ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"id">()));

        constexpr std::string_view kAllowedRouteColumn = "route";
        ruvia::db_query routeAccess;
        routeAccess
            .select(ruvia::db_expr::table_column("access", service::vpn::entities::VpnEffectiveRouteAccessEntity::column_name<"virtual_cidr">()).as(kAllowedRouteColumn))
            .from(service::vpn::entities::VpnEffectiveRouteAccessEntity::table_name(), "access")
            .where(ruvia::db_expr::table_column("access", service::vpn::entities::VpnEffectiveRouteAccessEntity::column_name<"peer_id">()) == ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"id">()));
        ruvia::db_query edgeAccess;
        edgeAccess
            .select(ruvia::db_expr::binary(ruvia::db_expr::table_column("access", service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"edge_address">()), Op::concat, ruvia::db_expr::value("/32").cast(ruvia::db_data_type::text)))
            .from(service::vpn::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
            .where(ruvia::db_expr::table_column("access", service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"peer_id">()) == ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"id">()));
        ruvia::db_query hubAccess;
        hubAccess
            .select(ruvia::db_expr::value(service::message::vpn::kHubRoute).cast(ruvia::db_data_type::text))
            .from(service::vpn::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
            .where(ruvia::db_expr::table_column("access", service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"peer_id">()) == ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"id">()));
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
            ruvia::db_order_term{ ruvia::db_expr::table_column("access", service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"edge_address">()) }
        };
        edgeAddressQuery
            .select(ruvia::pg_expr::jsonb_agg(ruvia::db_expr::table_column("access", service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"edge_address">()), edgeAddressOrder))
            .from(service::vpn::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
            .where(ruvia::db_expr::table_column("access", service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"peer_id">()) == ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"id">()));

        const auto emptyRoutes = ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
        const auto networkEnabled = ruvia::db_expr::binary(ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"status">()), Op::equal, ruvia::db_expr::value("enabled"));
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
        auto queryBuilder = db(c).template repository<service::vpn::entities::VpnPeerEntity>().query_builder("peer");
        queryBuilder.select({ { "id", ruvia::pg_expr::jsonb_build_object({ detail::jsonKey("peerId"), ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"id">()), detail::jsonKey("name"), ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"name">()), detail::jsonKey("publicKey"), ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"public_key">()), detail::jsonKey("networkEnabled"), networkEnabled, detail::jsonKey("assignedIpv4"), ruvia::db_expr::call("host", { ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">()) }), detail::jsonKey("hubPublicKey"), ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"hub_public_key">()), detail::jsonKey("hubEndpoint"), ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"hub_endpoint">()), detail::jsonKey("hubListenPort"), ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"hub_listen_port">()), detail::jsonKey("mtu"), ruvia::db_expr::value(1280).cast(ruvia::db_data_type::integer), detail::jsonKey("persistentKeepalive"), ruvia::db_expr::value(30).cast(ruvia::db_data_type::integer), detail::jsonKey("configRevision"), ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"config_revision">()), detail::jsonKey("edgeNodeIds"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(selectionQuery), emptyRoutes }), detail::jsonKey("allowedRoutes"), allowedRoutes, detail::jsonKey("edgeAddresses"), edgeAddresses }) }, { "hub_public_key", ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"hub_public_key">()) }, { "hub_endpoint", ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"hub_endpoint">()) } }).template join<service::vpn::entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"id">()) == ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"network_id">())).where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"user_id">()) == ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()) == "windows").and_where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"client_managed">()) == true).and_where(ruvia::db_expr::table_column("peer", service::vpn::entities::VpnPeerEntity::column_name<"status">()) == "active").and_where(ruvia::db_expr::table_column("network", service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null());
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(21004, "Windows VPN 配置不存在或不属于当前用户", 404);
        }
        if (!service::common::wireguard::validManagedKey(detail::rowValue(rows.front(), 1)) || detail::rowValue(rows.front(), 2).empty()) {
            service::common::fail(21005, "VPN Hub 尚未配置完成", 503);
        }
        co_return std::string(detail::rowValue(rows.front(), 0));
    }

    // Network of a desktop Peer; vpn change ids are network ids.
    template <typename Context>
    ruvia::task<std::string> desktopPeerNetworkId(Context& c, std::string_view id) {
        requireUuid(id, "VPN Peer ID 无效");
        auto queryBuilder = db(c).template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        queryBuilder.select({ { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        const auto rows = co_await queryBuilder.get_raw_many();
        co_return rows.empty() ? std::string{} : rows.front()[0].template as<std::string>().value_or(std::string{});
    }

    template <typename Context>
    ruvia::task<void> desktopDeletePeer(Context& c, std::string_view id) {
        using Peer = service::vpn::entities::VpnPeerEntity;
        requireUuid(id, "VPN Peer ID 无效");
        const auto publicKey = co_await db(c).in_transaction([&c, id](ruvia::db_transaction& tx) -> ruvia::task<std::optional<std::string>> {
            auto existingBuilder = tx.template repository<Peer>().query_builder();
            existingBuilder
                .select({ { "status", ruvia::db_expr::column(Peer::column_name<"status">()) }, { "public_key", ruvia::db_expr::column(Peer::column_name<"public_key">()) } })
                .where(ruvia::db_expr::column(Peer::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
                .and_where(ruvia::db_expr::column(Peer::column_name<"user_id">()) == ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid))
                .and_where(ruvia::db_expr::column(Peer::column_name<"peer_type">()) == "windows")
                .and_where(ruvia::db_expr::column(Peer::column_name<"client_managed">()) == true)
                .lock({ .mode_ = ruvia::db_row_lock::update });
            const auto rows = co_await existingBuilder.get_raw_many();
            if (rows.empty()) {
                service::common::fail(21004, "Windows VPN 配置不存在或不属于当前用户", 404);
            }
            if (detail::rowValue(rows.front(), 0) == "revoked") {
                co_return std::nullopt;
            }
            auto updateBuilder = tx.template repository<Peer>().update_builder();
            updateBuilder
                .set(Peer::column<"status">().set("revoked"))
                .set(Peer::column<"revoked_at">().set_now())
                .set(Peer::column<"updated_at">().set_now())
                .where(ruvia::db_expr::column(Peer::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
            (void)co_await updateBuilder.execute();
            co_return std::string(detail::rowValue(rows.front(), 1));
        });
        if (publicKey) {
            co_await service::system::OutboxService::notifyCommitted(c);
        }
        (void)co_await redis(c).del(service::message::vpn::desktopSessionKey(id));
        if (publicKey) {
            if (service::common::wireguard::validKey(*publicKey)) {
                (void)co_await control(c, service::message::vpn::kRemovePeerOperation, *publicKey);
            }
            co_await audit(c, c.userId, "vpn.desktop.revoke", "vpn_peer", id, "success", "{}");
            (void)co_await reconcileHub(c);
        }
    }

    template <typename Context>
    ruvia::task<std::string> openDesktopSession(Context& c, std::string_view peerId) {
        // Ownership, selections and current authorization must be valid before
        // the connection can create demand. A saved Peer alone creates none.
        (void)co_await desktopPeerConfig(c, peerId);
        const auto connectionId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        co_await renewDesktopSession(c, peerId, connectionId);
        std::exception_ptr failure;
        try {
            co_await reconcileHub(c);
        } catch (...) {
            failure = std::current_exception();
        }
        if (failure) {
            co_await closeDesktopSession(c, peerId, connectionId);
            std::rethrow_exception(failure);
        }
        co_return connectionId;
    }

    template <typename Context>
    ruvia::task<void> renewDesktopSession(Context& c, std::string_view peerId, std::string_view connectionId) {
        const auto key = service::message::vpn::desktopSessionKey(peerId);
        const auto duration = std::to_string(service::message::vpn::kDesktopSessionLeaseMs);
        const std::string_view keys[]{ key };
        const std::string_view arguments[]{ connectionId, duration };
        const auto reply = co_await redis(c).eval(R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now)
redis.call('ZADD',KEYS[1],now+tonumber(ARGV[2]),ARGV[1])
redis.call('PEXPIRE',KEYS[1],ARGV[2])
return 1
)lua",
                                                  keys,
                                                  arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() != 1) {
            service::utils::redis::throwValue("renew desktop VPN session", reply);
        }
    }

    template <typename Context>
    ruvia::task<void> closeDesktopSession(Context& c, std::string_view peerId, std::string_view connectionId) {
        // A request-bound executor retains the HTTP stop token even after
        // with_options(). Close the lease in an independent job on its owner.
        auto [complete, done] = ruvia::make_one_shot<std::exception_ptr>(c.worker());
        const auto posted = c.template worker_state<ruvia::web_worker_ref>().post(
            [complete = std::move(complete), peerId = std::string(peerId), connectionId = std::string(connectionId)](ruvia::web_worker_context& worker) -> ruvia::task<void> {
                std::exception_ptr failure;
                try {
                    co_await closeDesktopSessionOnWorker(worker, peerId, connectionId);
                } catch (...) {
                    failure = std::current_exception();
                }
                if (!complete.complete(failure).accepted() && failure) {
                    std::rethrow_exception(failure);
                }
            }
        );
        if (posted.status() == ruvia::post_status::stopping) {
            co_return;
        }
        if (!posted.accepted()) {
            throw std::runtime_error("Worker rejected desktop VPN session cleanup");
        }
        auto result = co_await done.wait();
        if (result.status() != ruvia::wait_status::worker_stopping) {
            if (auto failure = std::move(result).take_value()) {
                std::rethrow_exception(failure);
            }
        }
    }

  private:
    static ruvia::task<void> closeDesktopSessionOnWorker(ruvia::web_worker_context& c, std::string_view peerId, std::string_view connectionId);

    static void requireUuid(std::string_view id, std::string_view message);

    template <typename Context>
    static ruvia::task<std::string> ensureDefaultNetwork(Context& c) {
        using Network = service::vpn::entities::VpnNetworkEntity;
        auto fastQuery = db(c).template repository<Network>().query_builder();
        fastQuery
            .select({ { "id", ruvia::db_expr::column(Network::column_name<"id">()).cast(ruvia::db_data_type::text) }, { "overlay_cidr", ruvia::db_expr::column(Network::column_name<"overlay_cidr">()) }, { "status", ruvia::db_expr::column(Network::column_name<"status">()) } })
            .where(ruvia::db_expr::column(Network::column_name<"name">()) == kDefaultNetworkName)
            .and_where(ruvia::db_expr::column(Network::column_name<"deleted_at">()).is_null())
            .limit(1);
        const auto fastRows = co_await fastQuery.get_raw_many();
        if (!fastRows.empty() && detail::rowValue(fastRows.front(), 1) == kDefaultOverlayCidr && detail::rowValue(fastRows.front(), 2) == "enabled") {
            co_return std::string(detail::rowValue(fastRows.front(), 0));
        }

        const auto hubPublicKey =
            std::string(c.env().get("VPN_HUB_PUBLIC_KEY").value_or(""));
        const auto hubEndpoint =
            std::string(c.env().get("VPN_HUB_ENDPOINT").value_or(""));
        const auto hubListenPort = c.env().template get<std::uint16_t>("VPN_HUB_LISTEN_PORT").value_or(51820);
        auto [networkId, changed] = co_await db(c).in_transaction([&c, &hubPublicKey, &hubEndpoint, hubListenPort](ruvia::db_transaction& transaction) -> ruvia::task<std::pair<std::string, bool>> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnDefaultNetwork);
            auto existingQueryBuilder = transaction.template repository<Network>().query_builder();
            existingQueryBuilder
                .select({ { "id", ruvia::db_expr::column(Network::column_name<"id">()).cast(ruvia::db_data_type::text) }, { "overlay_cidr", ruvia::db_expr::column(Network::column_name<"overlay_cidr">()) }, { "status", ruvia::db_expr::column(Network::column_name<"status">()) } })
                .where(ruvia::db_expr::column(Network::column_name<"name">()) == kDefaultNetworkName)
                .and_where(ruvia::db_expr::column(Network::column_name<"deleted_at">()).is_null())
                .limit(1);
            const auto existing = co_await existingQueryBuilder.get_raw_many();
            std::string networkId;
            bool needsUpdate = false;
            if (!existing.empty()) {
                networkId = detail::rowValue(existing.front(), 0);
                needsUpdate = detail::rowValue(existing.front(), 1) != kDefaultOverlayCidr || detail::rowValue(existing.front(), 2) != "enabled";
            } else {
                const std::array<std::string_view, 7> insertColumns{ Network::column_name<"id">(), Network::column_name<"name">(), Network::column_name<"overlay_cidr">(), Network::column_name<"hub_public_key">(), Network::column_name<"hub_endpoint">(), Network::column_name<"hub_listen_port">(), Network::column_name<"created_by">() };
                auto insertBuilder = transaction.template repository<Network>().insert_builder();
                ruvia::db_values_builder insertValues(insertColumns);
                insertValues.row({ ruvia::db_expr::value(kDefaultNetworkId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(kDefaultNetworkName), ruvia::db_expr::value(kDefaultOverlayCidr), ruvia::db_expr::value(hubPublicKey), ruvia::db_expr::value(hubEndpoint), ruvia::db_expr::value(static_cast<int>(hubListenPort)), ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid) });

                const std::array<ruvia::borrowed_text, 1> conflictColumns1{ { Network::column_name<"id">() } };

                const std::array<ruvia::db_assignment, 4> conflictUpdates3{ { { Network::column_name<"name">(), ruvia::db_expr::excluded(Network::column_name<"name">()) }, { Network::column_name<"overlay_cidr">(), ruvia::db_expr::excluded(Network::column_name<"overlay_cidr">()) }, { Network::column_name<"deleted_at">(), ruvia::db_expr::null() }, { Network::column_name<"updated_at">(), ruvia::db_expr::now() } } };
                const std::array<ruvia::borrowed_text, 4> updatedColumns2{ { Network::column_name<"name">(), Network::column_name<"overlay_cidr">(), Network::column_name<"deleted_at">(), Network::column_name<"updated_at">() } };
                insertBuilder.insert_from(insertColumns, insertValues.query()).on_conflict({ .conflict_target_ = conflictColumns1, .update_columns_ = updatedColumns2, .update_set_ = conflictUpdates3 }).returning({ { "id", ruvia::db_expr::column(Network::column_name<"id">()).cast(ruvia::db_data_type::text) } });
                const auto inserted = co_await insertBuilder.get_raw_many();
                if (inserted.empty()) {
                    service::common::fail(21006, "默认 iot-server VPN 网络创建失败", 500);
                }
                networkId = detail::rowValue(inserted.front(), 0);
                if constexpr (requires { c.userId; }) {
                    if (!c.userId.empty()) {
                        co_await service::auth::ResourceAcl::grantCreatorManage(
                            transaction,
                            c.template worker_state<service::common::UuidV7State>(),
                            c.userId,
                            "vpn_network",
                            networkId
                        );
                    }
                }
            }
            if (needsUpdate) {
                auto updateBuilder = transaction.template repository<Network>().update_builder();
                updateBuilder.set(Network::column<"name">().set(kDefaultNetworkName)).set(Network::column<"overlay_cidr">().set(kDefaultOverlayCidr)).set(Network::column<"status">().set("enabled")).set(Network::column<"deleted_at">().set_null()).set(Network::column<"updated_at">().set_now()).where(ruvia::db_expr::column(Network::column_name<"id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid));
                (void)co_await updateBuilder.execute();
            }
            co_return std::pair{ std::move(networkId), existing.empty() || needsUpdate };
        });
        if (changed) {
            co_await service::system::OutboxService::notifyCommitted(c);
        }
        co_return std::move(networkId);
    }

    template <typename Builder>
    static void applyVpnReadScope(
        Builder& builder,
        const service::auth::AclActor& actor,
        ruvia::db_expr networkIdExpr,
        ruvia::db_expr edgeNodeIdExpr
    ) {
        if (actor.superadmin) {
            return;
        }
        using Op = ruvia::db_binary_operator;
        using Network = service::vpn::entities::VpnNetworkEntity;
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
                                  Op::in,
                                  ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "vpn_network", "read"))
        )
                                  .is_true();
        const auto netOwner = ruvia::db_expr::binary(
                                  ruvia::db_expr(networkIdExpr).cast(ruvia::db_data_type::text),
                                  Op::in,
                                  ruvia::db_expr::subquery(ownedNetworks)
        )
                                  .is_true();
        const auto edgeGrant = ruvia::db_expr::binary(
                                   ruvia::db_expr(edgeNodeIdExpr).cast(ruvia::db_data_type::text),
                                   Op::in,
                                   ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))
        )
                                   .is_true();
        const auto edgeOwner = ruvia::db_expr::binary(
                                   ruvia::db_expr(edgeNodeIdExpr).cast(ruvia::db_data_type::text),
                                   Op::in,
                                   ruvia::db_expr::subquery(ownedEdges)
        )
                                   .is_true();
        builder.and_where(((netGrant || netOwner) || edgeGrant) || edgeOwner);
    }

    template <typename Context>
    static ruvia::task<void> requireNetworkAccess(
        Context& c,
        std::string_view networkId,
        std::string_view requiredAction
    ) {
        using Network = service::vpn::entities::VpnNetworkEntity;
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (actor.superadmin ||
            co_await service::auth::ResourceAcl::hasAccess(c, actor, "vpn_network", networkId, requiredAction)) {
            co_return;
        }
        auto networkBuilder = db(c).template repository<Network>().query_builder();
        networkBuilder.select({ { "created_by", ruvia::db_expr::column(Network::column_name<"created_by">()).cast(ruvia::db_data_type::text) } })
            .where(ruvia::db_expr::column(Network::column_name<"id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid))
            .and_where(ruvia::db_expr::column(Network::column_name<"deleted_at">()).is_null())
            .limit(1);
        const auto rows = co_await networkBuilder.get_raw_many();
        if (!rows.empty() && detail::rowValue(rows.front(), 0) == actor.userId) {
            co_return;
        }
        service::common::fail(kPermissionDeniedErrorCode, "没有该 VPN 网络操作权限", 403);
    }

    template <typename Context>
    static ruvia::task<void> requireDesktopSelectionAccess(
        Context& c,
        std::string_view networkId,
        const std::vector<std::string>& edgeNodeIds
    ) {
        using Network = service::vpn::entities::VpnNetworkEntity;
        using Edge = service::edge_node::entities::EdgeNodeEntity;
        using Op = ruvia::db_binary_operator;
        const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
        if (actor.superadmin) {
            co_return;
        }
        if (co_await service::auth::ResourceAcl::hasAccess(c, actor, "vpn_network", networkId, "control")) {
            co_return;
        }
        auto networkBuilder = db(c).template repository<Network>().query_builder();
        networkBuilder.select({ { "created_by", ruvia::db_expr::column(Network::column_name<"created_by">()).cast(ruvia::db_data_type::text) } })
            .where(ruvia::db_expr::column(Network::column_name<"id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid))
            .and_where(ruvia::db_expr::column(Network::column_name<"deleted_at">()).is_null())
            .limit(1);
        const auto networkRows = co_await networkBuilder.get_raw_many();
        if (!networkRows.empty() && detail::rowValue(networkRows.front(), 0) == actor.userId) {
            co_return;
        }
        if (edgeNodeIds.empty()) {
            auto anyEdgeBuilder = db(c).template repository<Edge>().query_builder("edge");
            anyEdgeBuilder.select({ { "id", ruvia::db_expr::table_column("edge", Edge::column_name<"id">()).cast(ruvia::db_data_type::text) } })
                .where((ruvia::db_expr::table_column("edge", Edge::column_name<"approved_by">()) == ruvia::db_expr::value(actor.userId).cast(ruvia::db_data_type::uuid)) || ruvia::db_expr::binary(ruvia::db_expr::table_column("edge", Edge::column_name<"id">()).cast(ruvia::db_data_type::text), Op::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))).is_true())
                .limit(1);
            const auto edgeRows = co_await anyEdgeBuilder.get_raw_many();
            if (edgeRows.empty()) {
                service::common::fail(kPermissionDeniedErrorCode, "没有可用的桌面 VPN 权限", 403);
            }
            co_return;
        }
        std::vector<ruvia::db_expr> selectedIds;
        selectedIds.reserve(edgeNodeIds.size());
        for (const auto& edgeId : edgeNodeIds) {
            selectedIds.push_back(ruvia::db_expr::value(edgeId).cast(ruvia::db_data_type::uuid));
        }
        auto authorizedBuilder = db(c).template repository<Edge>().query_builder("edge");
        authorizedBuilder.select({ { "total", ruvia::db_expr::count() } })
            .where(ruvia::db_expr::binary(ruvia::db_expr::table_column("edge", Edge::column_name<"id">()), Op::in, ruvia::db_expr::list(selectedIds)).is_true())
            .and_where((ruvia::db_expr::table_column("edge", Edge::column_name<"approved_by">()) == ruvia::db_expr::value(actor.userId).cast(ruvia::db_data_type::uuid)) || ruvia::db_expr::binary(ruvia::db_expr::table_column("edge", Edge::column_name<"id">()).cast(ruvia::db_data_type::text), Op::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(actor, "edge_node", "read"))).is_true());
        const auto authRows = co_await authorizedBuilder.get_raw_many();
        const auto authorizedCount = authRows.empty() ? 0 : authRows.front()[0].template as<std::int64_t>().value_or(0);
        if (authorizedCount != static_cast<std::int64_t>(edgeNodeIds.size())) {
            service::common::fail(kPermissionDeniedErrorCode, "包含无权访问的 Edge 节点", 403);
        }
    }

    template <typename Context>
    static ruvia::task<std::vector<std::string>> findExpiredDesktopPeers(
        Context& c,
        std::optional<std::string_view> networkId
    ) {
        using Op = ruvia::db_binary_operator;
        using Peer = service::vpn::entities::VpnPeerEntity;
        const auto updatedIdleMs = ruvia::db_expr::call("floor", { ruvia::db_expr::binary(ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::db_expr::binary(ruvia::db_expr::now(), Op::subtract, ruvia::db_expr::column(Peer::column_name<"updated_at">()))), Op::multiply, ruvia::db_expr::value(1000)) }).cast(ruvia::db_data_type::big_int);
        const auto handshakeIdleMs = ruvia::db_expr::call("floor", { ruvia::db_expr::binary(ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::db_expr::binary(ruvia::db_expr::now(), Op::subtract, ruvia::db_expr::coalesce({ ruvia::db_expr::column(Peer::column_name<"last_handshake_at">()), ruvia::db_expr::column(Peer::column_name<"updated_at">()) }))), Op::multiply, ruvia::db_expr::value(1000)) }).cast(ruvia::db_data_type::big_int);
        const auto handshakeExpired = ruvia::db_expr::binary(
            ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(Peer::column_name<"last_handshake_at">())),
            Op::or_,
            ruvia::db_expr::binary(handshakeIdleMs, Op::greater_equal, ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs * 4))
        );
        auto candidatesBuilder = db(c).template repository<Peer>().query_builder();
        candidatesBuilder
            .select({ { "id", ruvia::db_expr::column(Peer::column_name<"id">()).cast(ruvia::db_data_type::text) } })
            .where(ruvia::db_expr::column(Peer::column_name<"peer_type">()) == "windows")
            .and_where(ruvia::db_expr::column(Peer::column_name<"client_managed">()).is_true())
            .and_where(ruvia::db_expr::column(Peer::column_name<"status">()) != "revoked")
            .and_where(updatedIdleMs >= ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs))
            .and_where(handshakeExpired.is_true());
        if (networkId && !networkId->empty()) {
            candidatesBuilder.and_where(ruvia::db_expr::column(Peer::column_name<"network_id">()) == ruvia::db_expr::value(*networkId).cast(ruvia::db_data_type::uuid));
        }
        const auto staleRows = co_await candidatesBuilder.get_raw_many();
        std::vector<std::string> expired;
        for (const auto& row : staleRows) {
            const auto peerId = detail::rowValue(row, 0);
            const auto key = service::message::vpn::desktopSessionKey(peerId);
            const std::string_view keys[]{ key };
            const auto reply = co_await redis(c).eval(
                service::message::vpn::kDesktopSessionDeadlineScript,
                keys,
                std::span<const std::string_view>{}
            );
            if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != 2 ||
                reply.array()[0].kind() != ruvia::redis_value::kind_type::integer ||
                reply.array()[1].kind() != ruvia::redis_value::kind_type::integer) {
                service::utils::redis::throwValue("desktop VPN peer lease", reply);
            }
            if (reply.array()[1].integer() <= reply.array()[0].integer()) {
                expired.emplace_back(peerId);
            }
        }
        co_return expired;
    }

    template <typename Db>
    static ruvia::task<std::optional<std::uint32_t>> allocateAddressFromDb(
        Db& db,
        std::string_view networkId,
        const service::utils::network::Ipv4Cidr& overlay,
        const std::vector<std::string>& expiredDesktopPeers
    ) {
        using Op = ruvia::db_binary_operator;
        using Peer = service::vpn::entities::VpnPeerEntity;
        const auto edgeRevokedIdleMs = ruvia::db_expr::call("floor", { ruvia::db_expr::binary(ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::db_expr::binary(ruvia::db_expr::now(), Op::subtract, ruvia::db_expr::column(Peer::column_name<"updated_at">()))), Op::multiply, ruvia::db_expr::value(1000)) }).cast(ruvia::db_data_type::big_int);
        auto staleEdgeBuilder = db.template repository<Peer>().delete_builder();
        staleEdgeBuilder
            .where(ruvia::db_expr::column(Peer::column_name<"network_id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid))
            .and_where(ruvia::db_expr::column(Peer::column_name<"peer_type">()) == "edge")
            .and_where(ruvia::db_expr::column(Peer::column_name<"status">()) == "revoked")
            .and_where(edgeRevokedIdleMs >= ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs));
        (void)co_await staleEdgeBuilder.execute();

        if (!expiredDesktopPeers.empty()) {
            const auto updatedIdleMs = ruvia::db_expr::call("floor", { ruvia::db_expr::binary(ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::db_expr::binary(ruvia::db_expr::now(), Op::subtract, ruvia::db_expr::column(Peer::column_name<"updated_at">()))), Op::multiply, ruvia::db_expr::value(1000)) }).cast(ruvia::db_data_type::big_int);
            const auto handshakeIdleMs = ruvia::db_expr::call("floor", { ruvia::db_expr::binary(ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::db_expr::binary(ruvia::db_expr::now(), Op::subtract, ruvia::db_expr::coalesce({ ruvia::db_expr::column(Peer::column_name<"last_handshake_at">()), ruvia::db_expr::column(Peer::column_name<"updated_at">()) }))), Op::multiply, ruvia::db_expr::value(1000)) }).cast(ruvia::db_data_type::big_int);
            const auto handshakeExpired = ruvia::db_expr::binary(
                ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(Peer::column_name<"last_handshake_at">())),
                Op::or_,
                ruvia::db_expr::binary(handshakeIdleMs, Op::greater_equal, ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs * 4))
            );
            auto revokeBuilder = db.template repository<Peer>().update_builder();
            revokeBuilder
                .set(Peer::column<"status">().set("revoked"))
                .set(Peer::column<"revoked_at">().set_now())
                .set(Peer::column<"updated_at">().set_now())
                .where(ruvia::db_expr::column(Peer::column_name<"network_id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid))
                .and_where(Peer::column<"id">().in(std::span<const std::string>(expiredDesktopPeers)))
                .and_where(ruvia::db_expr::column(Peer::column_name<"status">()) != "revoked")
                .and_where(updatedIdleMs >= ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs))
                .and_where(handshakeExpired.is_true());
            (void)co_await revokeBuilder.execute();
        }
        const auto reusable = ruvia::db_expr::binary(
            ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()), Op::not_equal, ruvia::db_expr::value("windows")),
            Op::or_,
            ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()), Op::not_equal, ruvia::db_expr::value("revoked"))
        );
        auto queryBuilder = db.template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        queryBuilder.select({ { "assigned_ipv4", ruvia::db_expr::call("host", { ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">()) }) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid)).and_where(reusable.is_true());
        const auto rows = co_await queryBuilder.get_raw_many();
        std::unordered_set<std::uint32_t> used;
        for (const auto& row : rows) {
            if (const auto value = service::utils::network::parseIpv4(detail::rowValue(row, 0))) {
                used.emplace(*value);
            }
        }
        for (std::uint32_t offset = 2; offset + 1 < overlay.size(); ++offset) {
            const auto candidate = *service::utils::network::hostAddress(overlay, offset);
            if (!used.contains(candidate)) {
                co_return candidate;
            }
        }
        service::common::fail(21007, "VPN Overlay 地址池已耗尽", 409);
    }

    template <typename Context>
    static ruvia::task<void> validateAllowedRoutes(
        Context& c,
        std::string_view networkId,
        const std::vector<std::string>& routes
    ) {
        if (routes.empty()) {
            co_return;
        }
        for (const auto& route : routes) {
            if (!service::utils::network::parseCidr(route, 1, 30)) {
                service::common::fail(21001, "Peer 授权路由 CIDR 无效", 400);
            }
        }
        auto queryBuilder = db(c).template repository<service::vpn::entities::VpnRouteEntity>().query_builder();
        queryBuilder.select({ { "virtual_cidr", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">()) } }).where(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"network_id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"enabled">()) == true);
        const auto rows = co_await queryBuilder.get_raw_many();
        std::unordered_set<std::string> allowed;
        for (const auto& row : rows) {
            allowed.emplace(detail::rowValue(row, 0));
        }
        for (const auto& route : routes) {
            if (!allowed.contains(route)) {
                service::common::fail(21011, "Peer 授权路由不属于该 VPN 网络", 403);
            }
        }
    }

    template <typename Context>
    static ruvia::task<void> queueEdgeConfig(Context& c, std::string_view peerId) {
        co_await controlVoid(c, service::message::vpn::kQueueEdgeConfigOperation, service::message::rpc::encodeLinePair(peerId, c.userId));
    }

    template <typename Context>
    static ruvia::task<void> syncEdgeRoutes(Context& c, std::string_view peerId, std::string_view networkId, std::string_view edgeNodeId) {
        service::message::vpn::EdgeRouteSync request;
        request.set<"peerId">(peerId).set<"networkId">(networkId).set<"edgeNodeId">(edgeNodeId).set<"actorId">(std::string_view(c.userId));
        co_await controlVoid(c, service::message::vpn::kSyncEdgeRoutesOperation, service::message::rpc::encode(request));
    }

    template <typename Context>
    static ruvia::task<void> discardEdgePeer(Context& c, std::string_view id) {
        co_await db(c, "coordination").in_transaction([id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
            auto removalBuilder = transaction.template repository<service::vpn::entities::VpnPeerEntity>().delete_builder();
            removalBuilder.where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()) == "edge").and_where(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()) == "revoked");
            (void)co_await removalBuilder.execute();
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    static ruvia::task<void> audit(Context& c, std::string_view actor, std::string_view action, std::string_view resource, std::string_view resourceId, std::string_view outcome, std::string_view details) {
        const auto auditId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const std::array<std::string_view, 7> insertColumns{ service::device::entities::SecurityAuditLogEntity::column_name<"id">(), service::device::entities::SecurityAuditLogEntity::column_name<"actor_user_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"action">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_type">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"outcome">(), service::device::entities::SecurityAuditLogEntity::column_name<"details">() };
        auto insertBuilder = db(c).template repository<service::device::entities::SecurityAuditLogEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ ruvia::db_expr::value(auditId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(actor).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(action), ruvia::db_expr::value(resource), ruvia::db_expr::null_if(ruvia::db_expr::value(resourceId).cast(ruvia::db_data_type::text), ruvia::db_expr::value("").cast(ruvia::db_data_type::text)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(outcome), ruvia::db_expr::value(details).cast(ruvia::db_data_type::jsonb) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
    }

    template <typename Context>
    static ruvia::task<std::string> control(Context& c, std::string_view operation, std::string payload) {
        const auto& port = service::common::requirePort<service::common::VpnControlPort>(c, "VPN control port is not registered");
        if constexpr (std::is_same_v<std::remove_cvref_t<Context>, ruvia::web_worker_context>) {
            co_return co_await port.notifyFromWorker(c, operation, std::move(payload));
        } else {
            co_return co_await port.executeOperation(service::common::connectionContext(c), operation, std::move(payload));
        }
    }

    template <typename Context>
    static ruvia::task<void> controlVoid(Context& c, std::string_view operation, std::string payload) {
        (void)co_await control(c, operation, std::move(payload));
    }

    template <typename Context>
    static ruvia::task<void> reconcileHub(Context& c) {
        co_await controlVoid(c, service::message::vpn::kReconcileOperation, std::string{});
    }
};

} // namespace service::vpn
