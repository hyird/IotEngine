#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <context.h>
#include <cstdint>
#include <db_query.h>
#include <db_repository.h>
#include <exception>
#include <limits>
#include <memory>
#include <model.h>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include "service/common/http.h"
#include "service/common/message.h"
#include "service/common/uuid.h"
#include "service/common/wireguard.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.types.h"
#include "service/utils/json.h"
#include "service/utils/rpc_client.h"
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

inline ruvia::db_expr jsonKey(ruvia::db_query& query, std::string_view key) {
    return ruvia::db_expr(ruvia::db_expr::value(key).expression(query)).cast(ruvia::db_data_type::text).expression(query);
}

template <typename Db>
ruvia::task<void> validateSelectedEdges(Db& db, std::string_view networkId, const std::vector<std::string>& ids) {
    if (ids.empty()) {
        co_return;
    }
    using Op = ruvia::db_binary_operator;
    ruvia::db_query query;
    std::vector<ruvia::db_expr> selectedIds;
    selectedIds.reserve(ids.size());
    for (const auto& id : ids) {
        selectedIds.push_back(ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(ruvia::db_data_type::uuid).expression(query));
    }
    auto queryBuilder = db.template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder("edge");
    queryBuilder.select({ { "id", ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">(), "edge").expression(query) } }).distinct().template join<service::vpn::entities::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">(), "peer").expression(query), Op::equal, ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">(), "edge").expression(query)).expression(query)).owned())).template join<service::vpn::entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">(), "network").expression(query), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), "peer").expression(query)).expression(query)).owned())).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">(), "edge").expression(query), Op::in, ruvia::db_expr::list(selectedIds).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"enrollment_status">(), "edge").expression(query), Op::equal, ruvia::db_expr::value("approved").expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">(), "peer").expression(query), Op::equal, ruvia::db_expr::value("edge").expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">(), "peer").expression(query), Op::equal, ruvia::db_expr::value("active").expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), "peer").expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(networkId).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">(), "network").expression(query), Op::equal, ruvia::db_expr::value("enabled").expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">(), "network").expression(query)).expression(query)).owned()));
    const auto rows = co_await queryBuilder.get_raw_many();
    if (rows.size() != ids.size()) {
        service::common::fail(21001, "所选 Edge 节点尚未批准或没有可用的 VPN 网络", 400);
    }
}

inline std::string hostText(std::uint32_t address) {
    return std::to_string((address >> 24U) & 0xffU) + "." +
        std::to_string((address >> 16U) & 0xffU) + "." +
        std::to_string((address >> 8U) & 0xffU) + "." +
        std::to_string(address & 0xffU);
}

inline std::string rowValue(const auto& row, std::size_t index) {
    return std::string(row[index].value().value_or(std::string_view{}));
}

} // namespace detail

class VpnService final {
  public:
    static VpnService& instance() {
        static thread_local VpnService value;
        return value;
    }

    template <typename Context>
    ruvia::task<std::string> networks(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string> keyword, std::optional<std::string> status) {
        using Op = ruvia::db_binary_operator;
        page = std::max<std::int64_t>(1, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
        if (page - 1 > std::numeric_limits<std::int64_t>::max() / pageSize) {
            service::common::fail(21001, "分页超出允许范围", 400);
        }
        const auto defaultNetworkId = co_await ensureDefaultNetwork(c);
        ruvia::db_query count;
        auto countBuilder = c.db().template repository<service::vpn::entities::VpnNetworkEntity>().query_builder("n");
        countBuilder.select({ { "value0", ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(count) }).expression(count) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">(), "n").expression(count), Op::equal, ruvia::db_expr(ruvia::db_expr::value(defaultNetworkId).expression(count)).cast(ruvia::db_data_type::uuid).expression(count)).expression(count)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">(), "n").expression(count)).expression(count)).owned()));
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + *keyword + "%";
            countBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"name">(), "n").expression(count), Op::i_like, ruvia::db_expr::value(pattern).expression(count)).expression(count)).owned()));
        }
        if (status && !status->empty()) {
            countBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">(), "n").expression(count), Op::equal, ruvia::db_expr::value(*status).expression(count)).expression(count)).owned()));
        }
        const auto countRows = co_await countBuilder.get_raw_many();
        const auto total = integer(detail::rowValue(countRows.front(), 0));
        ruvia::db_query peerCount;
        peerCount.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(peerCount) }).expression(peerCount)))
            .from(service::vpn::entities::VpnPeerEntity::table_name(), "p")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), "p").expression(peerCount), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">(), "n").expression(peerCount)).expression(peerCount)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">(), "p").expression(peerCount), Op::not_equal, ruvia::db_expr::value("revoked").expression(peerCount)).expression(peerCount)).owned()));
        ruvia::db_query routeCount;
        routeCount.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star().expression(routeCount) }).expression(routeCount)))
            .from(service::vpn::entities::VpnRouteEntity::table_name(), "r")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"network_id">(), "r").expression(routeCount), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">(), "n").expression(routeCount)).expression(routeCount)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"enabled">(), "r").expression(routeCount), Op::equal, ruvia::db_expr::value(true).expression(routeCount)).expression(routeCount)).owned()));
        ruvia::db_query listQuery;
        auto listQueryBuilder = c.db().template repository<service::vpn::entities::VpnNetworkEntity>().query_builder("n");
        listQueryBuilder.select({ { "id", ruvia::db_expr::call("jsonb_build_object", { detail::jsonKey(listQuery, "id"), ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">(), "n").expression(listQuery), detail::jsonKey(listQuery, "name"), ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"name">(), "n").expression(listQuery), detail::jsonKey(listQuery, "overlayCidr"), ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">(), "n").expression(listQuery), detail::jsonKey(listQuery, "hubPublicKey"), ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"hub_public_key">(), "n").expression(listQuery), detail::jsonKey(listQuery, "hubEndpoint"), ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"hub_endpoint">(), "n").expression(listQuery), detail::jsonKey(listQuery, "hubListenPort"), ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"hub_listen_port">(), "n").expression(listQuery), detail::jsonKey(listQuery, "status"), ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">(), "n").expression(listQuery), detail::jsonKey(listQuery, "peerCount"), ruvia::db_expr::subquery(peerCount).expression(listQuery), detail::jsonKey(listQuery, "routeCount"), ruvia::db_expr::subquery(routeCount).expression(listQuery), detail::jsonKey(listQuery, "createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"created_at">(), "n").expression(listQuery) }).expression(listQuery), detail::jsonKey(listQuery, "updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"updated_at">(), "n").expression(listQuery) }).expression(listQuery) }).expression(listQuery) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">(), "n").expression(listQuery), Op::equal, ruvia::db_expr(ruvia::db_expr::value(defaultNetworkId).expression(listQuery)).cast(ruvia::db_data_type::uuid).expression(listQuery)).expression(listQuery)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">(), "n").expression(listQuery)).expression(listQuery)).owned()));
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + *keyword + "%";
            listQueryBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"name">(), "n").expression(listQuery), Op::i_like, ruvia::db_expr::value(pattern).expression(listQuery)).expression(listQuery)).owned()));
        }
        if (status && !status->empty()) {
            listQueryBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">(), "n").expression(listQuery), Op::equal, ruvia::db_expr::value(*status).expression(listQuery)).expression(listQuery)).owned()));
        }
        listQueryBuilder.order_by(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"created_at">(), "n").expression(listQuery), ruvia::order_direction::desc).add_order_by(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">(), "n").expression(listQuery), ruvia::order_direction::desc).limit(static_cast<std::uint64_t>(pageSize)).offset(static_cast<std::uint64_t>((page - 1) * pageSize));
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
    ruvia::task<std::string> routes(Context& c, std::optional<std::string> networkId, std::optional<std::string> edgeNodeId = std::nullopt) {
        using Op = ruvia::db_binary_operator;
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::vpn::entities::VpnRouteEntity>().query_builder("r");
        queryBuilder.select({ { "id", ruvia::db_expr::call("jsonb_build_object", { detail::jsonKey(query, "id"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"id">(), "r").expression(query), detail::jsonKey(query, "networkId"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"network_id">(), "r").expression(query), detail::jsonKey(query, "edgePeerId"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"edge_peer_id">(), "r").expression(query), detail::jsonKey(query, "edgeNodeId"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">(), "p").expression(query), detail::jsonKey(query, "lanInterface"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"lan_interface">(), "r").expression(query), detail::jsonKey(query, "targetCidr"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"target_cidr">(), "r").expression(query), detail::jsonKey(query, "virtualCidr"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">(), "r").expression(query), detail::jsonKey(query, "mode"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"mode">(), "r").expression(query), detail::jsonKey(query, "natMode"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"nat_mode">(), "r").expression(query), detail::jsonKey(query, "status"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"status">(), "r").expression(query), detail::jsonKey(query, "enabled"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"enabled">(), "r").expression(query), detail::jsonKey(query, "lastError"), ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"last_error">(), "r").expression(query), detail::jsonKey(query, "createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"created_at">(), "r").expression(query) }).expression(query), detail::jsonKey(query, "updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"updated_at">(), "r").expression(query) }).expression(query) }).expression(query) } }).template join<service::vpn::entities::VpnPeerEntity>(ruvia::db_join_type::inner, "p", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "p").expression(query), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"edge_peer_id">(), "r").expression(query)).expression(query)).owned()));
        if (networkId && !networkId->empty()) {
            requireUuid(*networkId, "VPN 网络 ID 无效");
            queryBuilder.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"network_id">(), "r").expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(*networkId).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned()));
        }
        if (edgeNodeId && !edgeNodeId->empty()) {
            requireUuid(*edgeNodeId, "Edge 节点 ID 无效");
            queryBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">(), "p").expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(*edgeNodeId).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned()));
        }
        queryBuilder.order_by(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"created_at">(), "r").expression(query), ruvia::order_direction::desc).limit(1000);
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
        using Op = ruvia::db_binary_operator;
        requireUuid(id, "VPN 路由 ID 无效");
        ruvia::db_query current;
        auto currentBuilder = c.db().template repository<service::vpn::entities::VpnRouteEntity>().query_builder();
        currentBuilder.select({ { "edge_peer_id", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"edge_peer_id">()).expression(current) }, { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"network_id">()).expression(current) }, { "lan_interface", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"lan_interface">()).expression(current) }, { "target_cidr", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"target_cidr">()).expression(current) }, { "virtual_cidr", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">()).expression(current) }, { "mode", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"mode">()).expression(current) }, { "enabled", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"enabled">()).expression(current) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"id">()).expression(current), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(current)).cast(ruvia::db_data_type::uuid).expression(current)).expression(current)).owned()));
        const auto rows = co_await currentBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(21004, "VPN 路由不存在", 404);
        }
        const auto edgePeerId = detail::rowValue(rows.front(), 0);
        const auto currentInterface = detail::rowValue(rows.front(), 2);
        const auto currentTarget = detail::rowValue(rows.front(), 3);
        const auto currentVirtual = detail::rowValue(rows.front(), 4);
        const auto currentMode = detail::rowValue(rows.front(), 5);
        const auto currentEnabled = detail::rowValue(rows.front(), 6) == "t";
        const auto requestedTarget = optionalVpnText(payload.get<"targetCidr">());
        const auto requestedInterface = optionalVpnText(payload.get<"lanInterface">());
        const auto requestedMode = optionalVpnText(payload.get<"mode">());
        const auto& requestedEnabled = payload.get<"enabled">();
        if ((requestedTarget && *requestedTarget != currentTarget) ||
            (requestedInterface && *requestedInterface != currentInterface) ||
            (requestedMode && *requestedMode != currentMode) ||
            (requestedEnabled && requestedEnabled->value_ != currentEnabled)) {
            service::common::fail(21003, "VPN 映射中只有虚拟网段可以修改", 409);
        }
        const auto targetText = currentTarget;
        const auto virtualText = optionalVpnText(payload.get<"virtualCidr">()).value_or(currentVirtual);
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
        auto transaction = co_await c.db("vpn-address-allocation").begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kVpnAddressAllocation);
        ruvia::db_query conflictsQuery;
        auto conflictsQueryBuilder = transaction.template repository<service::vpn::entities::VpnRouteEntity>().query_builder();
        conflictsQueryBuilder.select({ { "target_cidr", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"target_cidr">()).expression(conflictsQuery) }, { "virtual_cidr", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">()).expression(conflictsQuery) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"id">()).expression(conflictsQuery), Op::not_equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(conflictsQuery)).cast(ruvia::db_data_type::uuid).expression(conflictsQuery)).expression(conflictsQuery)).owned()));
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
        ruvia::db_query update;
        auto updateBuilder = transaction.template repository<service::vpn::entities::VpnRouteEntity>().update_builder();
        updateBuilder.set({ service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">(), ruvia::db_expr::value(virtualCidr).expression(update) }).set({ service::vpn::entities::VpnRouteEntity::column_name<"last_error">(), ruvia::db_expr::value("").expression(update) }).set({ service::vpn::entities::VpnRouteEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(update) }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"id">()).expression(update), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(update)).cast(ruvia::db_data_type::uuid).expression(update)).expression(update)).owned()));
        (void)co_await updateBuilder.execute();
        co_await transaction.commit();
        co_await audit(c, c.userId, "vpn.route.update", "vpn_route", id, "success", "{}");
        co_await queueEdgeConfig(c, edgePeerId);
        (void)co_await reconcileHub(c);
    }

    template <typename Context>
    ruvia::task<std::string> peers(Context& c, std::optional<std::string> networkId, std::optional<std::string> edgeNodeId = std::nullopt) {
        using Op = ruvia::db_binary_operator;
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::vpn::entities::VpnPeerEntity>().query_builder("p");
        queryBuilder.select({ { "id", ruvia::db_expr::call("jsonb_build_object", { detail::jsonKey(query, "id"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "p").expression(query), detail::jsonKey(query, "networkId"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), "p").expression(query), detail::jsonKey(query, "peerType"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">(), "p").expression(query), detail::jsonKey(query, "edgeNodeId"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">(), "p").expression(query), detail::jsonKey(query, "userId"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"user_id">(), "p").expression(query), detail::jsonKey(query, "name"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"name">(), "p").expression(query), detail::jsonKey(query, "publicKey"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"public_key">(), "p").expression(query), detail::jsonKey(query, "assignedIpv4"), ruvia::db_expr::call("host", { ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">(), "p").expression(query) }).expression(query), detail::jsonKey(query, "allowedRoutes"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"allowed_routes">(), "p").expression(query), detail::jsonKey(query, "status"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">(), "p").expression(query), detail::jsonKey(query, "configRevision"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"config_revision">(), "p").expression(query), detail::jsonKey(query, "lastHandshakeAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"last_handshake_at">(), "p").expression(query) }).expression(query), detail::jsonKey(query, "createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"created_at">(), "p").expression(query) }).expression(query) }).expression(query) } });
        if (networkId && !networkId->empty()) {
            requireUuid(*networkId, "VPN 网络 ID 无效");
            queryBuilder.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), "p").expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(*networkId).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned()));
        }
        if (edgeNodeId && !edgeNodeId->empty()) {
            requireUuid(*edgeNodeId, "Edge 节点 ID 无效");
            queryBuilder.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">(), "p").expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(*edgeNodeId).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned()));
        }
        queryBuilder.order_by(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"created_at">(), "p").expression(query), ruvia::order_direction::desc).limit(1000);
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
        if (requestedNetworkId && !service::common::isUuid(*requestedNetworkId)) {
            service::common::fail(21001, "VPN 网络 ID 无效", 400);
        }
        if (requestedNetworkId && *requestedNetworkId != defaultNetworkId) {
            service::common::fail(21003, "VPN 仅使用默认 iot-server 网络", 409);
        }
        const auto networkId = defaultNetworkId;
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
        std::string reusableEdgePeerId;
        if (peerType == "edge") {
            edgeNodeId = optionalVpnText(payload.get<"edgeNodeId">()).value_or("");
            if (!service::common::isUuid(edgeNodeId)) {
                service::common::fail(21001, "Edge 节点 ID 无效", 400);
            }
        } else if (publicKey.empty()) {
            service::common::fail(21001, "Windows Peer 必须提供公钥", 400);
        }
        using Op = ruvia::db_binary_operator;
        ruvia::db_query networkQuery;
        auto networkQueryBuilder = c.db().template repository<service::vpn::entities::VpnNetworkEntity>().query_builder();
        networkQueryBuilder.select({ { "overlay_cidr", ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">()).expression(networkQuery) }, { "status", ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">()).expression(networkQuery) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">()).expression(networkQuery), Op::equal, ruvia::db_expr(ruvia::db_expr::value(networkId).expression(networkQuery)).cast(ruvia::db_data_type::uuid).expression(networkQuery)).expression(networkQuery)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).expression(networkQuery)).expression(networkQuery)).owned()));
        const auto networkRows = co_await networkQueryBuilder.get_raw_many();
        if (networkRows.empty()) {
            service::common::fail(21004, "VPN 网络不存在", 404);
        }
        if (detail::rowValue(networkRows.front(), 1) != "enabled") {
            service::common::fail(21003, "VPN 网络已停用", 409);
        }
        if (peerType == "edge") {
            ruvia::db_query edgeQuery;
            const auto vpnCapability = ruvia::db_expr::binary(
                                           ruvia::db_expr::binary(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"capability">()).expression(edgeQuery), Op::json_get, ruvia::db_expr(ruvia::db_expr::value("vpn").expression(edgeQuery)).cast(ruvia::db_data_type::text).expression(edgeQuery)).expression(edgeQuery),
                                           Op::json_get_text,
                                           ruvia::db_expr(ruvia::db_expr::value("publicKey").expression(edgeQuery)).cast(ruvia::db_data_type::text).expression(edgeQuery)
            )
                                           .expression(edgeQuery);
            auto edgeQueryBuilder = c.db().template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
            edgeQueryBuilder.select({ { "value0", ruvia::db_expr::coalesce({ vpnCapability, ruvia::db_expr::value("").expression(edgeQuery) }).expression(edgeQuery) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">()).expression(edgeQuery), Op::equal, ruvia::db_expr(ruvia::db_expr::value(edgeNodeId).expression(edgeQuery)).cast(ruvia::db_data_type::uuid).expression(edgeQuery)).expression(edgeQuery)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"enrollment_status">()).expression(edgeQuery), Op::equal, ruvia::db_expr::value("approved").expression(edgeQuery)).expression(edgeQuery)).owned()));
            const auto edgeRows = co_await edgeQueryBuilder.get_raw_many();
            if (edgeRows.empty()) {
                service::common::fail(21004, "Edge 节点不存在或尚未批准", 404);
            }
            const auto reportedKey = detail::rowValue(edgeRows.front(), 0);
            publicKey = service::common::wireguard::validManagedKey(reportedKey) ? reportedKey : std::string{};
            ruvia::db_query existingQuery;
            const auto revokedFirst = ruvia::db_expr::case_when(
                                          { { ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()).expression(existingQuery), Op::equal, ruvia::db_expr::value("revoked").expression(existingQuery)).expression(existingQuery),
                                              ruvia::db_expr(ruvia::db_expr::value(1).expression(existingQuery)).cast(ruvia::db_data_type::integer).expression(existingQuery) } },
                                          ruvia::db_expr(ruvia::db_expr::value(0).expression(existingQuery)).cast(ruvia::db_data_type::integer).expression(existingQuery)
            )
                                          .expression(existingQuery);
            auto existingQueryBuilder = c.db().template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
            existingQueryBuilder.select({ { "id", ruvia::db_expr(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).expression(existingQuery)).cast(ruvia::db_data_type::text).expression(existingQuery) }, { "status", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()).expression(existingQuery) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).expression(existingQuery), Op::equal, ruvia::db_expr(ruvia::db_expr::value(networkId).expression(existingQuery)).cast(ruvia::db_data_type::uuid).expression(existingQuery)).expression(existingQuery)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()).expression(existingQuery), Op::equal, ruvia::db_expr(ruvia::db_expr::value(edgeNodeId).expression(existingQuery)).cast(ruvia::db_data_type::uuid).expression(existingQuery)).expression(existingQuery)).owned())).order_by(revokedFirst).add_order_by(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"created_at">()).expression(existingQuery), ruvia::order_direction::desc).limit(1);
            const auto existing = co_await existingQueryBuilder.get_raw_many();
            if (!existing.empty()) {
                if (detail::rowValue(existing.front(), 1) != "revoked") {
                    service::common::fail(21002, "该 Edge 节点已经加入 VPN 网络", 409);
                }
                reusableEdgePeerId = detail::rowValue(existing.front(), 0);
            }
            userId.clear();
        }
        const auto overlay = service::utils::network::parseCidr(detail::rowValue(networkRows.front(), 0), 16, 30);
        if (!overlay) {
            service::common::fail(21005, "VPN 网络 Overlay 配置损坏", 500);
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
        const auto id = reusableEdgePeerId.empty() ? service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>())
                                                   : reusableEdgePeerId;
        const bool edge = peerType == "edge";
        const auto status = publicKey.empty() ? "pending" : "active";
        const auto allowedRoutesJson = detail::jsonArray(allowedRoutes);
        // Address allocation here and route mapping in the VPN feature both take
        // lock::kVpnAddressAllocation. The feature maps routes in its own transaction
        // on this Worker, so no transaction of this request may hold the lock while
        // the sync-edge-routes reply is awaited. An edge peer is mapped while its row
        // is revoked: neither Hub reconciliation nor an edge capability report installs
        // a revoked peer's key, so a failed mapping never exposes a half-created peer.
        // A new edge peer is therefore first committed revoked, reserving its address.
        if (reusableEdgePeerId.empty()) {
            auto transaction = co_await c.db("vpn-address-allocation").begin_transaction();
            co_await transaction.advisory_lock(service::message::lock::kVpnAddressAllocation);
            const auto assigned = co_await allocateAddressFromDb(c, transaction, networkId, *overlay);
            const auto assignedText = detail::hostText(*assigned);
            ruvia::db_query insert;
            const std::array<std::string_view, 11> insertColumns{ service::vpn::entities::VpnPeerEntity::column_name<"id">(), service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), service::vpn::entities::VpnPeerEntity::column_name<"peer_type">(), service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">(), service::vpn::entities::VpnPeerEntity::column_name<"user_id">(), service::vpn::entities::VpnPeerEntity::column_name<"name">(), service::vpn::entities::VpnPeerEntity::column_name<"public_key">(), service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">(), service::vpn::entities::VpnPeerEntity::column_name<"allowed_routes">(), service::vpn::entities::VpnPeerEntity::column_name<"status">(), service::vpn::entities::VpnPeerEntity::column_name<"revoked_at">() };
            auto insertBuilder = transaction.template repository<service::vpn::entities::VpnPeerEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ ruvia::db_expr(ruvia::db_expr::value(id).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr(ruvia::db_expr::value(networkId).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr::value(peerType).expression(insert), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr(ruvia::db_expr::value(edgeNodeId).expression(insert)).cast(ruvia::db_data_type::text).expression(insert), ruvia::db_expr(ruvia::db_expr::value("").expression(insert)).cast(ruvia::db_data_type::text).expression(insert)).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr(ruvia::db_expr::value(userId).expression(insert)).cast(ruvia::db_data_type::text).expression(insert), ruvia::db_expr(ruvia::db_expr::value("").expression(insert)).cast(ruvia::db_data_type::text).expression(insert)).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr::value(name).expression(insert), ruvia::db_expr::value(publicKey).expression(insert), ruvia::db_expr(ruvia::db_expr::value(assignedText).expression(insert)).cast(ruvia::db_data_type::inet).expression(insert), ruvia::db_expr(ruvia::db_expr::value(allowedRoutesJson).expression(insert)).cast(ruvia::db_data_type::jsonb).expression(insert), ruvia::db_expr::value(edge ? "revoked" : status).expression(insert), edge ? ruvia::db_expr::call("now").expression(insert) : ruvia::db_expr::null().expression(insert) });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
            co_await transaction.commit();
        }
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
                if (reusableEdgePeerId.empty()) {
                    co_await discardEdgePeer(c, id);
                }
                std::rethrow_exception(failure);
            }
            auto transaction = co_await c.db("vpn-address-allocation").begin_transaction();
            co_await transaction.advisory_lock(service::message::lock::kVpnAddressAllocation);
            ruvia::db_query reactivation;
            auto reactivationBuilder = transaction.template repository<service::vpn::entities::VpnPeerEntity>().update_builder();
            reactivationBuilder.set({ service::vpn::entities::VpnPeerEntity::column_name<"name">(), ruvia::db_expr::value(name).expression(reactivation) }).set({ service::vpn::entities::VpnPeerEntity::column_name<"public_key">(), ruvia::db_expr::value(publicKey).expression(reactivation) }).set({ service::vpn::entities::VpnPeerEntity::column_name<"allowed_routes">(), ruvia::db_expr(ruvia::db_expr::value(allowedRoutesJson).expression(reactivation)).cast(ruvia::db_data_type::jsonb).expression(reactivation) }).set({ service::vpn::entities::VpnPeerEntity::column_name<"status">(), ruvia::db_expr::value(status).expression(reactivation) }).set({ service::vpn::entities::VpnPeerEntity::column_name<"revoked_at">(), ruvia::db_expr::null().expression(reactivation) }).set({ service::vpn::entities::VpnPeerEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(reactivation) }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).expression(reactivation), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(reactivation)).cast(ruvia::db_data_type::uuid).expression(reactivation)).expression(reactivation)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()).expression(reactivation), Op::equal, ruvia::db_expr::value("edge").expression(reactivation)).expression(reactivation)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()).expression(reactivation), Op::equal, ruvia::db_expr::value("revoked").expression(reactivation)).expression(reactivation)).owned())).returning({ { "id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).expression(reactivation) } });
            const auto reactivated = co_await reactivationBuilder.get_raw_many();
            if (reactivated.empty()) {
                // A concurrent request for the same EdgeNode reactivated this row first.
                service::common::fail(21002, "该 Edge 节点已经加入 VPN 网络", 409);
            }
            co_await transaction.commit();
        }
        co_await audit(c, c.userId, reusableEdgePeerId.empty() ? "vpn.peer.create" : "vpn.peer.reactivate", "vpn_peer", id, "success", "{}");
        if (peerType == "edge") {
            co_await queueEdgeConfig(c, id);
        }
        (void)co_await reconcileHub(c);
        co_return id;
    }

    template <typename Context>
    ruvia::task<void> revokePeer(Context& c, std::string_view id) {
        requireUuid(id, "VPN Peer ID 无效");
        using Op = ruvia::db_binary_operator;
        ruvia::db_query update;
        auto updateBuilder = c.db().template repository<service::vpn::entities::VpnPeerEntity>().update_builder();
        updateBuilder.set({ service::vpn::entities::VpnPeerEntity::column_name<"status">(), ruvia::db_expr::value("revoked").expression(update) }).set({ service::vpn::entities::VpnPeerEntity::column_name<"revoked_at">(), ruvia::db_expr::call("now").expression(update) }).set({ service::vpn::entities::VpnPeerEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(update) }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).expression(update), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(update)).cast(ruvia::db_data_type::uuid).expression(update)).expression(update)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()).expression(update), Op::not_equal, ruvia::db_expr::value("revoked").expression(update)).expression(update)).owned())).returning({ { "public_key", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"public_key">()).expression(update) }, { "edge_node_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()).expression(update) } });
        const auto rows = co_await updateBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(21004, "VPN Peer 不存在或已撤销", 404);
        }
        const auto key = detail::rowValue(rows.front(), 0);
        // Format-only check: any key that may be on the Hub interface must be removable.
        if (service::common::wireguard::validKey(key)) {
            (void)co_await control(c, service::message::vpn::kRemovePeerOperation, key);
        }
        const auto edgeNode = detail::rowValue(rows.front(), 1);
        if (!edgeNode.empty()) {
            co_await queueEdgeConfig(c, id);
        }
        co_await audit(c, c.userId, "vpn.peer.revoke", "vpn_peer", id, "success", "{}");
        (void)co_await reconcileHub(c);
    }

    template <typename Context>
    ruvia::task<void> syncPeer(Context& c, std::string_view id) {
        requireUuid(id, "VPN Peer ID 无效");
        using Op = ruvia::db_binary_operator;
        ruvia::db_query current;
        auto currentBuilder = c.db().template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        currentBuilder.select({ { "edge_node_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">()).expression(current) }, { "peer_type", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()).expression(current) }, { "status", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()).expression(current) }, { "network_id", ruvia::db_expr(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).expression(current)).cast(ruvia::db_data_type::text).expression(current) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).expression(current), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(current)).cast(ruvia::db_data_type::uuid).expression(current)).expression(current)).owned()));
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
        const auto edgeNodeId = detail::rowValue(rows.front(), 0);
        const auto networkId = detail::rowValue(rows.front(), 3);
        // The feature maps routes under lock::kVpnAddressAllocation in its own transaction.
        co_await syncEdgeRoutes(c, id, networkId, edgeNodeId);
        co_await queueEdgeConfig(c, id);
        (void)co_await reconcileHub(c);
    }

    template <typename Context>
    ruvia::task<std::string> desktopDevices(Context& c) {
        using Op = ruvia::db_binary_operator;
        ruvia::db_query routeQuery;
        const std::array routeOrder{
            ruvia::db_order_term{ ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">(), "route").expression(routeQuery) }
        };
        routeQuery
            .select(ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">(), "route").expression(routeQuery) }, false, routeOrder).expression(routeQuery)))
            .from(service::vpn::entities::VpnRouteEntity::table_name(), "route")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"edge_peer_id">(), "route").expression(routeQuery), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "peer").expression(routeQuery)).expression(routeQuery)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"network_id">(), "route").expression(routeQuery), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">(), "network").expression(routeQuery)).expression(routeQuery)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"enabled">(), "route").expression(routeQuery), Op::equal, ruvia::db_expr::value(true).expression(routeQuery)).expression(routeQuery)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"status">(), "route").expression(routeQuery), Op::equal, ruvia::db_expr::value("active").expression(routeQuery)).expression(routeQuery)).owned()));
        ruvia::db_query query;
        const auto emptyRoutes = ruvia::db_expr(ruvia::db_expr::value("[]").expression(query)).cast(ruvia::db_data_type::jsonb).expression(query);
        auto queryBuilder = c.db().template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder("edge");
        queryBuilder.select({ { "id", ruvia::db_expr::call("jsonb_build_object", { detail::jsonKey(query, "id"), ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">(), "edge").expression(query), detail::jsonKey(query, "name"), ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"name">(), "edge").expression(query), ruvia::db_expr::value("").expression(query) }).expression(query), detail::jsonKey(query, "imei"), ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"imei">(), "edge").expression(query), detail::jsonKey(query, "virtualCidrs"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(routeQuery).expression(query), emptyRoutes }).expression(query), detail::jsonKey(query, "assignedIpv4"), ruvia::db_expr::call("host", { ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">(), "peer").expression(query) }).expression(query) }).expression(query) }, { "value1", ruvia::db_expr(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">(), "edge").expression(query)).cast(ruvia::db_data_type::text).expression(query) } }).template join<service::vpn::entities::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"edge_node_id">(), "peer").expression(query), Op::equal, ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">(), "edge").expression(query)).expression(query)).owned())).template join<service::vpn::entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">(), "network").expression(query), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), "peer").expression(query)).expression(query)).owned())).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">(), "peer").expression(query), Op::equal, ruvia::db_expr::value("edge").expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">(), "peer").expression(query), Op::equal, ruvia::db_expr::value("active").expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"enrollment_status">(), "edge").expression(query), Op::equal, ruvia::db_expr::value("approved").expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"name">(), "network").expression(query), Op::equal, ruvia::db_expr::value(kDefaultNetworkName).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">(), "network").expression(query), Op::equal, ruvia::db_expr::value("enabled").expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">(), "network").expression(query)).expression(query)).owned())).order_by(ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"name">(), "edge").expression(query), ruvia::db_expr::value("").expression(query) }).expression(query)).add_order_by(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">(), "edge").expression(query));
        const auto rows = co_await queryBuilder.get_raw_many();
        std::string result{ "[" };
        for (std::size_t index = 0; index < rows.size(); ++index) {
            if (index) {
                result += ',';
            }
            // Use the same live session source as EdgeService::fillNode. Database
            // telemetry timestamps do not represent the lifetime of a WebSocket.
            const auto session = co_await c.redis().get(service::message::edge::sessionKey(detail::rowValue(rows[index], 1)));
            const auto device = detail::rowValue(rows[index], 0);
            result += std::string("{\"online\":") + (session.has_value() ? "true," : "false,") + device.substr(1);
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
        auto tx = co_await c.db("vpn-address-allocation").begin_transaction();
        // Serialize allocation and the public-key retry lookup together. A lost POST
        // response can safely be retried with the locally persisted keypair.
        co_await tx.advisory_lock(service::message::lock::kVpnAddressAllocation);
        using Op = ruvia::db_binary_operator;
        ruvia::db_query existingQuery;
        auto existingQueryBuilder = tx.template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        existingQueryBuilder.select({ { "id", ruvia::db_expr(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).expression(existingQuery)).cast(ruvia::db_data_type::text).expression(existingQuery) }, { "user_id", ruvia::db_expr(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"user_id">()).expression(existingQuery)).cast(ruvia::db_data_type::text).expression(existingQuery) }, { "status", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()).expression(existingQuery) }, { "client_managed", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"client_managed">()).expression(existingQuery) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"public_key">()).expression(existingQuery), Op::equal, ruvia::db_expr::value(publicKey).expression(existingQuery)).expression(existingQuery)).owned())).set_lock({ .mode_ = ruvia::db_row_lock::update });
        const auto existing = co_await existingQueryBuilder.get_raw_many();
        if (!existing.empty()) {
            const auto& row = existing.front();
            if (detail::rowValue(row, 1) != c.userId || detail::rowValue(row, 3) != "t") {
                service::common::fail(21002, "该 WireGuard 公钥已经被使用", 409);
            }
            if (detail::rowValue(row, 2) == "revoked") {
                service::common::fail(21009, "该 Windows VPN 注册已撤销", 410);
            }
            if (detail::rowValue(row, 2) != "active") {
                service::common::fail(21002, "该 WireGuard 公钥已经被使用", 409);
            }
            const auto id = detail::rowValue(row, 0);
            co_await tx.commit();
            co_await reconcileHub(c);
            // POST retries recover the original registration even if an Edge has
            // since been removed. Selection changes use the dedicated PATCH route.
            co_return co_await desktopPeerConfig(c, id);
        }
        ruvia::db_query networkQuery;
        auto networkQueryBuilder = tx.template repository<service::vpn::entities::VpnNetworkEntity>().query_builder();
        networkQueryBuilder.select({ { "id", ruvia::db_expr(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">()).expression(networkQuery)).cast(ruvia::db_data_type::text).expression(networkQuery) }, { "overlay_cidr", ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">()).expression(networkQuery) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"name">()).expression(networkQuery), Op::equal, ruvia::db_expr::value(kDefaultNetworkName).expression(networkQuery)).expression(networkQuery)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">()).expression(networkQuery), Op::equal, ruvia::db_expr::value("enabled").expression(networkQuery)).expression(networkQuery)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).expression(networkQuery)).expression(networkQuery)).owned())).set_lock({ .mode_ = ruvia::db_row_lock::share });
        const auto network = co_await networkQueryBuilder.get_raw_many();
        if (network.empty()) {
            service::common::fail(21004, "VPN 网络不存在或已停用", 404);
        }
        const auto networkId = detail::rowValue(network.front(), 0);
        const auto overlay = service::utils::network::parseCidr(detail::rowValue(network.front(), 1), 16, 30);
        if (!overlay) {
            service::common::fail(21005, "VPN 网络 Overlay 配置损坏", 500);
        }
        co_await detail::validateSelectedEdges(tx, networkId, ids);
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const auto assigned = co_await allocateAddressFromDb(c, tx, networkId, *overlay);
        if (!assigned) {
            service::common::fail(21002, "VPN 网络地址已用尽", 409);
        }
        const auto assignedText = detail::hostText(*assigned);
        ruvia::db_query insert;
        const std::array<std::string_view, 10> insertColumns{ service::vpn::entities::VpnPeerEntity::column_name<"id">(), service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), service::vpn::entities::VpnPeerEntity::column_name<"peer_type">(), service::vpn::entities::VpnPeerEntity::column_name<"user_id">(), service::vpn::entities::VpnPeerEntity::column_name<"name">(), service::vpn::entities::VpnPeerEntity::column_name<"public_key">(), service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">(), service::vpn::entities::VpnPeerEntity::column_name<"allowed_routes">(), service::vpn::entities::VpnPeerEntity::column_name<"status">(), service::vpn::entities::VpnPeerEntity::column_name<"client_managed">() };
        auto insertBuilder = tx.template repository<service::vpn::entities::VpnPeerEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ ruvia::db_expr(ruvia::db_expr::value(id).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr(ruvia::db_expr::value(networkId).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr::value("windows").expression(insert), ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr::value(name).expression(insert), ruvia::db_expr::value(publicKey).expression(insert), ruvia::db_expr(ruvia::db_expr::value(assignedText).expression(insert)).cast(ruvia::db_data_type::inet).expression(insert), ruvia::db_expr(ruvia::db_expr::value("[]").expression(insert)).cast(ruvia::db_data_type::jsonb).expression(insert), ruvia::db_expr::value("active").expression(insert), ruvia::db_expr::value(true).expression(insert) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        for (const auto& edge : ids) {
            ruvia::db_query selection;
            const std::array<std::string_view, 2> selectionColumns{ service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"peer_id">(), service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"edge_node_id">() };
            auto selectionBuilder = tx.template repository<service::vpn::entities::VpnPeerEdgeSelectionEntity>().insert_builder();
            ruvia::db_values_builder selectionValues(selectionColumns);
            selectionValues.row({ ruvia::db_expr(ruvia::db_expr::value(id).expression(selection)).cast(ruvia::db_data_type::uuid).expression(selection), ruvia::db_expr(ruvia::db_expr::value(edge).expression(selection)).cast(ruvia::db_data_type::uuid).expression(selection) });
            selectionBuilder.insert_from(selectionColumns, selectionValues.query());
            (void)co_await selectionBuilder.execute();
        }
        co_await tx.commit();
        co_await audit(c, c.userId, "vpn.desktop.enroll", "vpn_peer", id, "success", "{}");
        (void)co_await reconcileHub(c);
        co_return co_await desktopPeerConfig(c, id);
    }

    template <typename Context>
    ruvia::task<std::string> desktopUpdatePeer(Context& c, std::string_view id, const VpnDesktopSelectionBody& payload) {
        requireUuid(id, "VPN Peer ID 无效");
        const auto ids = normalizeVpnNodeIds(payload.get<"edgeNodeIds">());
        auto tx = co_await c.db().begin_transaction();
        // Lock the parent before replacing children so concurrent PATCH requests
        // cannot merge two selections or race revocation.
        using Op = ruvia::db_binary_operator;
        ruvia::db_query parent;
        auto parentBuilder = tx.template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        parentBuilder.select({ { "network_id", ruvia::db_expr(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).expression(parent)).cast(ruvia::db_data_type::text).expression(parent) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).expression(parent), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(parent)).cast(ruvia::db_data_type::uuid).expression(parent)).expression(parent)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"user_id">()).expression(parent), Op::equal, ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(parent)).cast(ruvia::db_data_type::uuid).expression(parent)).expression(parent)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()).expression(parent), Op::equal, ruvia::db_expr::value("windows").expression(parent)).expression(parent)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"client_managed">()).expression(parent), Op::equal, ruvia::db_expr::value(true).expression(parent)).expression(parent)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()).expression(parent), Op::equal, ruvia::db_expr::value("active").expression(parent)).expression(parent)).owned())).set_lock({ .mode_ = ruvia::db_row_lock::update });
        const auto rows = co_await parentBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(21004, "Windows VPN 配置不存在或不属于当前用户", 404);
        }
        co_await detail::validateSelectedEdges(tx, detail::rowValue(rows.front(), 0), ids);
        ruvia::db_query removal;
        auto removalBuilder = tx.template repository<service::vpn::entities::VpnPeerEdgeSelectionEntity>().delete_builder();
        removalBuilder.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"peer_id">()).expression(removal), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(removal)).cast(ruvia::db_data_type::uuid).expression(removal)).expression(removal)).owned()));
        (void)co_await removalBuilder.execute();
        for (const auto& edge : ids) {
            ruvia::db_query selection;
            const std::array<std::string_view, 2> selectionColumns{ service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"peer_id">(), service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"edge_node_id">() };
            auto selectionBuilder = tx.template repository<service::vpn::entities::VpnPeerEdgeSelectionEntity>().insert_builder();
            ruvia::db_values_builder selectionValues(selectionColumns);
            selectionValues.row({ ruvia::db_expr(ruvia::db_expr::value(id).expression(selection)).cast(ruvia::db_data_type::uuid).expression(selection), ruvia::db_expr(ruvia::db_expr::value(edge).expression(selection)).cast(ruvia::db_data_type::uuid).expression(selection) });
            selectionBuilder.insert_from(selectionColumns, selectionValues.query());
            (void)co_await selectionBuilder.execute();
        }
        co_await tx.commit();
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
            ruvia::db_order_term{ ruvia::db_expr::column(service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"edge_node_id">(), "selection").expression(selectionQuery) }
        };
        selectionQuery
            .select(ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { ruvia::db_expr::column(service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"edge_node_id">(), "selection").expression(selectionQuery) }, false, selectionOrder).expression(selectionQuery)))
            .from(service::vpn::entities::VpnPeerEdgeSelectionEntity::table_name(), "selection")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEdgeSelectionEntity::column_name<"peer_id">(), "selection").expression(selectionQuery), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "peer").expression(selectionQuery)).expression(selectionQuery)).owned()));

        constexpr std::string_view kAllowedRouteColumn = "route";
        ruvia::db_query routeAccess;
        routeAccess
            .select(ruvia::db_expr(ruvia::db_expr::column(service::vpn::entities::VpnEffectiveRouteAccessEntity::column_name<"virtual_cidr">(), "access").expression(routeAccess)).as(kAllowedRouteColumn))
            .from(service::vpn::entities::VpnEffectiveRouteAccessEntity::table_name(), "access")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnEffectiveRouteAccessEntity::column_name<"peer_id">(), "access").expression(routeAccess), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "peer").expression(routeAccess)).expression(routeAccess)).owned()));
        ruvia::db_query edgeAccess;
        edgeAccess
            .select(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"edge_address">(), "access").expression(edgeAccess), Op::concat, ruvia::db_expr(ruvia::db_expr::value("/32").expression(edgeAccess)).cast(ruvia::db_data_type::text).expression(edgeAccess)).expression(edgeAccess)))
            .from(service::vpn::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"peer_id">(), "access").expression(edgeAccess), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "peer").expression(edgeAccess)).expression(edgeAccess)).owned()));
        ruvia::db_query hubAccess;
        hubAccess
            .select(ruvia::db_expr(ruvia::db_expr(ruvia::db_expr::value(service::message::vpn::kHubRoute).expression(hubAccess)).cast(ruvia::db_data_type::text).expression(hubAccess)))
            .from(service::vpn::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"peer_id">(), "access").expression(hubAccess), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "peer").expression(hubAccess)).expression(hubAccess)).owned()));
        routeAccess.combine(ruvia::db_set_operation::union_, edgeAccess);
        routeAccess.combine(ruvia::db_set_operation::union_, hubAccess);

        ruvia::db_query allowedQuery;
        const std::array allowedOrder{
            ruvia::db_order_term{ ruvia::db_expr::column(kAllowedRouteColumn, "allowed").expression(allowedQuery) }
        };
        allowedQuery
            .select(ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { ruvia::db_expr::column(kAllowedRouteColumn, "allowed").expression(allowedQuery) }, false, allowedOrder).expression(allowedQuery)))
            .from(routeAccess, "allowed");

        ruvia::db_query edgeAddressQuery;
        const std::array edgeAddressOrder{
            ruvia::db_order_term{ ruvia::db_expr::column(service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"edge_address">(), "access").expression(edgeAddressQuery) }
        };
        edgeAddressQuery
            .select(ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_agg", { ruvia::db_expr::column(service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"edge_address">(), "access").expression(edgeAddressQuery) }, false, edgeAddressOrder).expression(edgeAddressQuery)))
            .from(service::vpn::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnEffectiveEdgeAccessEntity::column_name<"peer_id">(), "access").expression(edgeAddressQuery), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "peer").expression(edgeAddressQuery)).expression(edgeAddressQuery)).owned()));

        ruvia::db_query query;
        const auto emptyRoutes = ruvia::db_expr(ruvia::db_expr::value("[]").expression(query)).cast(ruvia::db_data_type::jsonb).expression(query);
        const auto networkEnabled = ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"status">(), "network").expression(query), Op::equal, ruvia::db_expr::value("enabled").expression(query)).expression(query);
        const auto allowedRoutes = ruvia::db_expr::case_when(
                                       { { networkEnabled,
                                           ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(allowedQuery).expression(query), emptyRoutes }).expression(query) } },
                                       emptyRoutes
        )
                                       .expression(query);
        const auto edgeAddresses = ruvia::db_expr::case_when(
                                       { { networkEnabled,
                                           ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(edgeAddressQuery).expression(query), emptyRoutes }).expression(query) } },
                                       emptyRoutes
        )
                                       .expression(query);
        auto queryBuilder = c.db().template repository<service::vpn::entities::VpnPeerEntity>().query_builder("peer");
        queryBuilder.select({ { "id", ruvia::db_expr::call("jsonb_build_object", { detail::jsonKey(query, "peerId"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "peer").expression(query), detail::jsonKey(query, "name"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"name">(), "peer").expression(query), detail::jsonKey(query, "publicKey"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"public_key">(), "peer").expression(query), detail::jsonKey(query, "networkEnabled"), networkEnabled, detail::jsonKey(query, "assignedIpv4"), ruvia::db_expr::call("host", { ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">(), "peer").expression(query) }).expression(query), detail::jsonKey(query, "hubPublicKey"), ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"hub_public_key">(), "network").expression(query), detail::jsonKey(query, "hubEndpoint"), ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"hub_endpoint">(), "network").expression(query), detail::jsonKey(query, "hubListenPort"), ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"hub_listen_port">(), "network").expression(query), detail::jsonKey(query, "mtu"), ruvia::db_expr(ruvia::db_expr::value(1280).expression(query)).cast(ruvia::db_data_type::integer).expression(query), detail::jsonKey(query, "persistentKeepalive"), ruvia::db_expr(ruvia::db_expr::value(30).expression(query)).cast(ruvia::db_data_type::integer).expression(query), detail::jsonKey(query, "configRevision"), ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"config_revision">(), "peer").expression(query), detail::jsonKey(query, "edgeNodeIds"), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(selectionQuery).expression(query), emptyRoutes }).expression(query), detail::jsonKey(query, "allowedRoutes"), allowedRoutes, detail::jsonKey(query, "edgeAddresses"), edgeAddresses }).expression(query) }, { "hub_public_key", ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"hub_public_key">(), "network").expression(query) }, { "hub_endpoint", ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"hub_endpoint">(), "network").expression(query) } }).template join<service::vpn::entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">(), "network").expression(query), Op::equal, ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">(), "peer").expression(query)).expression(query)).owned())).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">(), "peer").expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"user_id">(), "peer").expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">(), "peer").expression(query), Op::equal, ruvia::db_expr::value("windows").expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"client_managed">(), "peer").expression(query), Op::equal, ruvia::db_expr::value(true).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">(), "peer").expression(query), Op::equal, ruvia::db_expr::value("active").expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">(), "network").expression(query)).expression(query)).owned()));
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(21004, "Windows VPN 配置不存在或不属于当前用户", 404);
        }
        if (!service::common::wireguard::validManagedKey(detail::rowValue(rows.front(), 1)) || detail::rowValue(rows.front(), 2).empty()) {
            service::common::fail(21005, "VPN Hub 尚未配置完成", 503);
        }
        co_return detail::rowValue(rows.front(), 0);
    }

    // Network of a desktop Peer; vpn change ids are network ids.
    template <typename Context>
    ruvia::task<std::string> desktopPeerNetworkId(Context& c, std::string_view id) {
        using Op = ruvia::db_binary_operator;
        requireUuid(id, "VPN Peer ID 无效");
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        queryBuilder.select({ { "network_id", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).expression(query) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned()));
        const auto rows = co_await queryBuilder.get_raw_many();
        co_return rows.empty() ? std::string{} : detail::rowValue(rows.front(), 0);
    }

    template <typename Context>
    ruvia::task<void> desktopDeletePeer(Context& c, std::string_view id) {
        using Op = ruvia::db_binary_operator;
        requireUuid(id, "VPN Peer ID 无效");
        ruvia::db_query update;
        auto updateBuilder = c.db().template repository<service::vpn::entities::VpnPeerEntity>().update_builder();
        updateBuilder.set({ service::vpn::entities::VpnPeerEntity::column_name<"status">(), ruvia::db_expr::value("revoked").expression(update) }).set({ service::vpn::entities::VpnPeerEntity::column_name<"revoked_at">(), ruvia::db_expr::call("now").expression(update) }).set({ service::vpn::entities::VpnPeerEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(update) }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).expression(update), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(update)).cast(ruvia::db_data_type::uuid).expression(update)).expression(update)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"user_id">()).expression(update), Op::equal, ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(update)).cast(ruvia::db_data_type::uuid).expression(update)).expression(update)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()).expression(update), Op::equal, ruvia::db_expr::value("windows").expression(update)).expression(update)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"client_managed">()).expression(update), Op::equal, ruvia::db_expr::value(true).expression(update)).expression(update)).owned())).returning({ { "public_key", ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"public_key">()).expression(update) } });
        const auto rows = co_await updateBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(21004, "Windows VPN 配置不存在或不属于当前用户", 404);
        }
        co_await audit(c, c.userId, "vpn.desktop.revoke", "vpn_peer", id, "success", "{}");
        (void)co_await reconcileHub(c);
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
        const auto reply = co_await c.redis().eval(R"lua(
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
        using Op = ruvia::db_binary_operator;
        using Peer = service::vpn::entities::VpnPeerEntity;
        const auto key = service::message::vpn::desktopSessionKey(peerId);
        const std::string_view keys[]{ key };
        const std::string_view arguments[]{ connectionId };
        // A late close removes only its own connection, including after reconnect.
        const auto reply = co_await c.redis().eval("return redis.call('ZREM',KEYS[1],ARGV[1])", keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("close desktop VPN session", reply);
        }
        ruvia::db_query touch;
        auto touchBuilder = c.db().template repository<Peer>().update_builder();
        touchBuilder
            .set({ Peer::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(touch) })
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column_name<"id">()).expression(touch), Op::equal, ruvia::db_expr(ruvia::db_expr::value(peerId).expression(touch)).cast(ruvia::db_data_type::uuid).expression(touch)).expression(touch)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column_name<"status">()).expression(touch), Op::equal, ruvia::db_expr::value("active").expression(touch)).expression(touch)).owned()));
        (void)co_await touchBuilder.execute();
        co_await reconcileHub(c);
    }

  private:
    static std::int64_t integer(std::string_view value, std::int64_t fallback = 0) {
        std::int64_t result{};
        const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
        return error == std::errc{} && end == value.data() + value.size() ? result : fallback;
    }

    static void requireUuid(std::string_view id, std::string_view message) {
        if (!service::common::isUuid(id)) {
            service::common::fail(21001, std::string(message), 400);
        }
    }

    template <typename Context>
    static ruvia::task<std::string> ensureDefaultNetwork(Context& c) {
        const auto hubPublicKey =
            std::string(c.env().get("VPN_HUB_PUBLIC_KEY").value_or(""));
        const auto hubEndpoint =
            std::string(c.env().get("VPN_HUB_ENDPOINT").value_or(""));
        const auto hubListenPort = c.env().template get<std::uint16_t>("VPN_HUB_LISTEN_PORT").value_or(51820);
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kVpnDefaultNetwork);
        using Op = ruvia::db_binary_operator;
        ruvia::db_query existingQuery;
        auto existingQueryBuilder = transaction.template repository<service::vpn::entities::VpnNetworkEntity>().query_builder();
        existingQueryBuilder.select({ { "id", ruvia::db_expr(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">()).expression(existingQuery)).cast(ruvia::db_data_type::text).expression(existingQuery) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"name">()).expression(existingQuery), Op::equal, ruvia::db_expr::value(kDefaultNetworkName).expression(existingQuery)).expression(existingQuery)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">()).expression(existingQuery)).expression(existingQuery)).owned())).limit(1);
        const auto existing = co_await existingQueryBuilder.get_raw_many();
        std::string networkId = std::string(kDefaultNetworkId);
        if (!existing.empty()) {
            networkId = detail::rowValue(existing.front(), 0);
        } else {
            ruvia::db_query insert;
            const std::array<std::string_view, 7> insertColumns{ service::vpn::entities::VpnNetworkEntity::column_name<"id">(), service::vpn::entities::VpnNetworkEntity::column_name<"name">(), service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">(), service::vpn::entities::VpnNetworkEntity::column_name<"hub_public_key">(), service::vpn::entities::VpnNetworkEntity::column_name<"hub_endpoint">(), service::vpn::entities::VpnNetworkEntity::column_name<"hub_listen_port">(), service::vpn::entities::VpnNetworkEntity::column_name<"created_by">() };
            auto insertBuilder = transaction.template repository<service::vpn::entities::VpnNetworkEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ ruvia::db_expr(ruvia::db_expr::value(kDefaultNetworkId).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr::value(kDefaultNetworkName).expression(insert), ruvia::db_expr::value(kDefaultOverlayCidr).expression(insert), ruvia::db_expr::value(hubPublicKey).expression(insert), ruvia::db_expr::value(hubEndpoint).expression(insert), ruvia::db_expr::value(static_cast<int>(hubListenPort)).expression(insert), ruvia::db_expr(ruvia::db_expr::value(c.userId).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert) });

            const std::array<ruvia::borrowed_text, 1> conflictColumns1{ { service::vpn::entities::VpnNetworkEntity::column_name<"id">() } };

            const std::array<ruvia::db_assignment, 4> conflictUpdates3{ { { service::vpn::entities::VpnNetworkEntity::column_name<"name">(), ruvia::db_expr::excluded(service::vpn::entities::VpnNetworkEntity::column_name<"name">()).expression(insert) }, { service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">(), ruvia::db_expr::excluded(service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">()).expression(insert) }, { service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">(), ruvia::db_expr::null().expression(insert) }, { service::vpn::entities::VpnNetworkEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(insert) } } };
            const std::array<ruvia::borrowed_text, 4> updatedColumns2{ { service::vpn::entities::VpnNetworkEntity::column_name<"name">(), service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">(), service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">(), service::vpn::entities::VpnNetworkEntity::column_name<"updated_at">() } };
            insertBuilder.insert_from(insertColumns, insertValues.query()).on_conflict({ .conflict_target_ = conflictColumns1, .update_columns_ = updatedColumns2, .update_set_ = conflictUpdates3 }).returning({ { "id", ruvia::db_expr(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">()).expression(insert)).cast(ruvia::db_data_type::text).expression(insert) } });
            const auto inserted = co_await insertBuilder.get_raw_many();
            if (inserted.empty()) {
                service::common::fail(21005, "默认 iot-server VPN 网络创建失败", 500);
            }
            networkId = detail::rowValue(inserted.front(), 0);
        }
        ruvia::db_query update;
        auto updateBuilder = transaction.template repository<service::vpn::entities::VpnNetworkEntity>().update_builder();
        updateBuilder.set({ service::vpn::entities::VpnNetworkEntity::column_name<"name">(), ruvia::db_expr::value(kDefaultNetworkName).expression(update) }).set({ service::vpn::entities::VpnNetworkEntity::column_name<"overlay_cidr">(), ruvia::db_expr::value(kDefaultOverlayCidr).expression(update) }).set({ service::vpn::entities::VpnNetworkEntity::column_name<"status">(), ruvia::db_expr::value("enabled").expression(update) }).set({ service::vpn::entities::VpnNetworkEntity::column_name<"deleted_at">(), ruvia::db_expr::null().expression(update) }).set({ service::vpn::entities::VpnNetworkEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(update) }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnNetworkEntity::column_name<"id">()).expression(update), Op::equal, ruvia::db_expr(ruvia::db_expr::value(networkId).expression(update)).cast(ruvia::db_data_type::uuid).expression(update)).expression(update)).owned()));
        (void)co_await updateBuilder.execute();
        co_await transaction.commit();
        co_return networkId;
    }

    template <typename Context, typename Db>
    static ruvia::task<std::optional<std::uint32_t>> allocateAddressFromDb(
        Context& c,
        Db& db,
        std::string_view networkId,
        const service::utils::network::Ipv4Cidr& overlay
    ) {
        using Op = ruvia::db_binary_operator;
        using Peer = service::vpn::entities::VpnPeerEntity;
        ruvia::db_query staleEdge;
        const auto edgeRevokedIdleMs = ruvia::db_expr(ruvia::db_expr::call("floor", { ruvia::db_expr::binary(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::call("now").expression(staleEdge), Op::subtract, ruvia::db_expr::column(Peer::column_name<"updated_at">()).expression(staleEdge)).expression(staleEdge)).extract(ruvia::db_date_part::epoch).expression(staleEdge), Op::multiply, ruvia::db_expr::value(1000).expression(staleEdge)).expression(staleEdge) }).expression(staleEdge)).cast(ruvia::db_data_type::big_int).expression(staleEdge);
        auto staleEdgeBuilder = db.template repository<Peer>().delete_builder();
        staleEdgeBuilder
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column_name<"network_id">()).expression(staleEdge), Op::equal, ruvia::db_expr(ruvia::db_expr::value(networkId).expression(staleEdge)).cast(ruvia::db_data_type::uuid).expression(staleEdge)).expression(staleEdge)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column_name<"peer_type">()).expression(staleEdge), Op::equal, ruvia::db_expr::value("edge").expression(staleEdge)).expression(staleEdge)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column_name<"status">()).expression(staleEdge), Op::equal, ruvia::db_expr::value("revoked").expression(staleEdge)).expression(staleEdge)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(edgeRevokedIdleMs, Op::greater_equal, ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs).expression(staleEdge)).expression(staleEdge)).owned()));
        (void)co_await staleEdgeBuilder.execute();

        ruvia::db_query candidates;
        const auto updatedIdleMs = ruvia::db_expr(ruvia::db_expr::call("floor", { ruvia::db_expr::binary(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::call("now").expression(candidates), Op::subtract, ruvia::db_expr::column(Peer::column_name<"updated_at">()).expression(candidates)).expression(candidates)).extract(ruvia::db_date_part::epoch).expression(candidates), Op::multiply, ruvia::db_expr::value(1000).expression(candidates)).expression(candidates) }).expression(candidates)).cast(ruvia::db_data_type::big_int).expression(candidates);
        const auto handshakeIdleMs = ruvia::db_expr(ruvia::db_expr::call("floor", { ruvia::db_expr::binary(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::call("now").expression(candidates), Op::subtract, ruvia::db_expr::coalesce({ ruvia::db_expr::column(Peer::column_name<"last_handshake_at">()).expression(candidates), ruvia::db_expr::column(Peer::column_name<"updated_at">()).expression(candidates) }).expression(candidates)).expression(candidates)).extract(ruvia::db_date_part::epoch).expression(candidates), Op::multiply, ruvia::db_expr::value(1000).expression(candidates)).expression(candidates) }).expression(candidates)).cast(ruvia::db_data_type::big_int).expression(candidates);
        const auto handshakeExpired = ruvia::db_expr::binary(
                                          ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(Peer::column_name<"last_handshake_at">()).expression(candidates)).expression(candidates),
                                          Op::or_,
                                          ruvia::db_expr::binary(handshakeIdleMs, Op::greater_equal, ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs * 4).expression(candidates)).expression(candidates)
        )
                                          .expression(candidates);
        auto candidatesBuilder = db.template repository<Peer>().query_builder();
        candidatesBuilder
            .select({ { "id", ruvia::db_expr(ruvia::db_expr::column(Peer::column_name<"id">()).expression(candidates)).cast(ruvia::db_data_type::text).expression(candidates) } })
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column_name<"network_id">()).expression(candidates), Op::equal, ruvia::db_expr(ruvia::db_expr::value(networkId).expression(candidates)).cast(ruvia::db_data_type::uuid).expression(candidates)).expression(candidates)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column_name<"peer_type">()).expression(candidates), Op::equal, ruvia::db_expr::value("windows").expression(candidates)).expression(candidates)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column_name<"status">()).expression(candidates), Op::not_equal, ruvia::db_expr::value("revoked").expression(candidates)).expression(candidates)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(updatedIdleMs, Op::greater_equal, ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs).expression(candidates)).expression(candidates)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(handshakeExpired).owned()));
        const auto staleRows = co_await candidatesBuilder.get_raw_many();
        for (const auto& row : staleRows) {
            const auto peerId = detail::rowValue(row, 0);
            const auto key = service::message::vpn::desktopSessionKey(peerId);
            const std::string_view keys[]{ key };
            const auto reply = co_await c.redis().eval(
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
                ruvia::db_query revoke;
                auto revokeBuilder = db.template repository<Peer>().update_builder();
                revokeBuilder
                    .set({ Peer::column_name<"status">(), ruvia::db_expr::value("revoked").expression(revoke) })
                    .set({ Peer::column_name<"revoked_at">(), ruvia::db_expr::call("now").expression(revoke) })
                    .set({ Peer::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(revoke) })
                    .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column_name<"id">()).expression(revoke), Op::equal, ruvia::db_expr(ruvia::db_expr::value(peerId).expression(revoke)).cast(ruvia::db_data_type::uuid).expression(revoke)).expression(revoke)).owned()))
                    .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column_name<"status">()).expression(revoke), Op::not_equal, ruvia::db_expr::value("revoked").expression(revoke)).expression(revoke)).owned()));
                (void)co_await revokeBuilder.execute();
            }
        }
        ruvia::db_query query;
        const auto reusable = ruvia::db_expr::binary(
                                  ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()).expression(query), Op::not_equal, ruvia::db_expr::value("windows").expression(query)).expression(query),
                                  Op::or_,
                                  ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()).expression(query), Op::not_equal, ruvia::db_expr::value("revoked").expression(query)).expression(query)
        )
                                  .expression(query);
        auto queryBuilder = db.template repository<service::vpn::entities::VpnPeerEntity>().query_builder();
        queryBuilder.select({ { "assigned_ipv4", ruvia::db_expr::call("host", { ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"assigned_ipv4">()).expression(query) }).expression(query) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"network_id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(networkId).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(reusable).owned()));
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
        using Op = ruvia::db_binary_operator;
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::vpn::entities::VpnRouteEntity>().query_builder();
        queryBuilder.select({ { "virtual_cidr", ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"virtual_cidr">()).expression(query) } }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"network_id">()).expression(query), Op::equal, ruvia::db_expr(ruvia::db_expr::value(networkId).expression(query)).cast(ruvia::db_data_type::uuid).expression(query)).expression(query)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnRouteEntity::column_name<"enabled">()).expression(query), Op::equal, ruvia::db_expr::value(true).expression(query)).expression(query)).owned()));
        const auto rows = co_await queryBuilder.get_raw_many();
        std::unordered_set<std::string> allowed;
        for (const auto& row : rows) {
            allowed.emplace(detail::rowValue(row, 0));
        }
        for (const auto& route : routes) {
            if (!allowed.contains(route)) {
                service::common::fail(21003, "Peer 授权路由不属于该 VPN 网络", 403);
            }
        }
    }

    template <typename Context>
    static ruvia::task<void> queueEdgeConfig(Context& c, std::string_view peerId) {
        (void)co_await control(c, service::message::vpn::kQueueEdgeConfigOperation, service::message::rpc::encodeLinePair(peerId, c.userId));
    }

    template <typename Context>
    static ruvia::task<void> syncEdgeRoutes(Context& c, std::string_view peerId, std::string_view networkId, std::string_view edgeNodeId) {
        service::message::vpn::EdgeRouteSync request;
        request.set<"peerId">(peerId).set<"networkId">(networkId).set<"edgeNodeId">(edgeNodeId).set<"actorId">(std::string_view(c.userId));
        (void)co_await control(c, service::message::vpn::kSyncEdgeRoutesOperation, service::message::rpc::encode(request));
    }

    template <typename Context>
    static ruvia::task<void> discardEdgePeer(Context& c, std::string_view id) {
        using Op = ruvia::db_binary_operator;
        auto transaction = co_await c.db("vpn-address-allocation").begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kVpnAddressAllocation);
        ruvia::db_query removal;
        auto removalBuilder = transaction.template repository<service::vpn::entities::VpnPeerEntity>().delete_builder();
        removalBuilder.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"id">()).expression(removal), Op::equal, ruvia::db_expr(ruvia::db_expr::value(id).expression(removal)).cast(ruvia::db_data_type::uuid).expression(removal)).expression(removal)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"peer_type">()).expression(removal), Op::equal, ruvia::db_expr::value("edge").expression(removal)).expression(removal)).owned())).and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::vpn::entities::VpnPeerEntity::column_name<"status">()).expression(removal), Op::equal, ruvia::db_expr::value("revoked").expression(removal)).expression(removal)).owned()));
        (void)co_await removalBuilder.execute();
        co_await transaction.commit();
    }

    template <typename Context>
    static ruvia::task<void> audit(Context& c, std::string_view actor, std::string_view action, std::string_view resource, std::string_view resourceId, std::string_view outcome, std::string_view details) {
        const auto auditId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        ruvia::db_query insert;
        const std::array<std::string_view, 7> insertColumns{ service::device::entities::SecurityAuditLogEntity::column_name<"id">(), service::device::entities::SecurityAuditLogEntity::column_name<"actor_user_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"action">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_type">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"outcome">(), service::device::entities::SecurityAuditLogEntity::column_name<"details">() };
        auto insertBuilder = c.db().template repository<service::device::entities::SecurityAuditLogEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ ruvia::db_expr(ruvia::db_expr::value(auditId).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr(ruvia::db_expr::value(actor).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr::value(action).expression(insert), ruvia::db_expr::value(resource).expression(insert), ruvia::db_expr(ruvia::db_expr::null_if(ruvia::db_expr(ruvia::db_expr::value(resourceId).expression(insert)).cast(ruvia::db_data_type::text).expression(insert), ruvia::db_expr(ruvia::db_expr::value("").expression(insert)).cast(ruvia::db_data_type::text).expression(insert)).expression(insert)).cast(ruvia::db_data_type::uuid).expression(insert), ruvia::db_expr::value(outcome).expression(insert), ruvia::db_expr(ruvia::db_expr::value(details).expression(insert)).cast(ruvia::db_data_type::jsonb).expression(insert) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
    }

    template <typename Context>
    static ruvia::task<std::string> control(Context& c, std::string_view operation, std::string payload) {
        co_return co_await service::utils::callRpc(c, service::message::vpn::kRpcComponent, operation, std::move(payload));
    }

    template <typename Context>
    static ruvia::task<void> reconcileHub(Context& c) {
        (void)co_await control(c, service::message::vpn::kReconcileOperation, std::string{});
    }
};

} // namespace service::vpn
