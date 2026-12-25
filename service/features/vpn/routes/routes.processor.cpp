#include "service/features/vpn/routes/routes.processor.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <optional>
#include <utility>

#include <ruvia/context.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/web_worker.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/vpn.entity.h"
#include "service/features/vpn/routes/routes.entity.h"
#include "service/features/vpn/routes/routes.protocol.h"
#include "service/infra/database/commit.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/utils/network.h"

namespace service::vpn::routes {

namespace {

enum class SyncOrigin : std::uint8_t {
    Manual,
    Capability,
};

struct BridgeRecord final {
    std::string_view lanInterface;
    std::optional<service::utils::network::Ipv4Cidr> target;
    std::string_view reason;
    const service::entities::VpnRouteEntity* existing{};
};

BridgeRecord bridgeRecord(const service::entities::EdgeNodeResourceEntity& row) {
    const std::string_view name = row.get<"device">().empty() ? row.get<"resource_key">() : row.get<"device">();
    if (!row.get<"is_up">()) {
        return { name, {}, "LAN 链路已断开" };
    }
    const auto& mode = row.get<"address_mode">();
    const auto address = row.is_null<"ipv4">() ? std::string_view{} : std::string_view(row.get<"ipv4">());
    if (mode == "dhcp" && (address.empty() || address == "0.0.0.0")) {
        return { name, {}, "等待 DHCP 分配 IPv4 地址" };
    }
    const auto prefix = row.is_null<"prefix_length">() ? 0 : row.get<"prefix_length">();
    if (const auto target = service::utils::network::networkCidr(address, prefix)) {
        if (!service::utils::network::isPrivateIpv4(*target)) {
            return { name, {}, "LAN 不是可映射的私有网段" };
        }
        // Older reports need not specify the address mode.
        return { name, target, {} };
    }
    if (mode == "static") {
        return { name, {}, "静态 IPv4 地址或前缀无效" };
    }
    return { name, {}, "LAN 没有可映射的 IPv4 地址或前缀" };
}

struct Allocation final {
    const service::entities::VpnRouteEntity* existing;
    std::optional<service::utils::network::Ipv4Cidr> target;
    std::optional<service::utils::network::Ipv4Cidr> virtualNetwork;
};

struct Mapping final {
    std::optional<service::utils::network::Ipv4Cidr> virtualNetwork;
    int errorCode{};
    std::string_view reason{};
};

Mapping planMapping(const BridgeRecord& bridge, const std::vector<BridgeRecord>& bridges, const std::vector<Allocation>& allocations) {
    if (!bridge.target) {
        return { {}, 0, bridge.reason };
    }
    const auto& target = *bridge.target;
    for (const auto& other : bridges) {
        if (&other != &bridge && (other.lanInterface == bridge.lanInterface || other.target == target)) {
            return { {}, 21002, "同一 Edge 的桥接接口或真实 LAN 网段重复" };
        }
    }
    std::optional<service::utils::network::Ipv4Cidr> reserved;
    for (const auto& route : allocations) {
        if (route.existing && route.existing == bridge.existing) {
            reserved = route.virtualNetwork;
            continue;
        }
        if (route.existing && route.target == target) {
            return { {}, 21002, "真实 LAN 已由同一 Edge 的其他接口保留" };
        }
        if (realTargetConflictsVirtual(target, route.virtualNetwork)) {
            return { {}, 21002, "真实 LAN 与已有虚拟网段重叠" };
        }
    }
    const auto available = [&](const service::utils::network::Ipv4Cidr& candidate) {
        if (candidate.overlaps(target)) {
            return false;
        }
        for (const auto& route : allocations) {
            if (bridge.existing && route.existing == bridge.existing) {
                continue;
            }
            if (virtualMappingConflicts(candidate, route.target, route.virtualNetwork)) {
                return false;
            }
        }
        return true;
    };
    const auto& pool = service::message::vpn::kVirtualLanPool;
    if (reserved && reserved->prefix == target.prefix && pool.contains(reserved->network) &&
        pool.contains(reserved->network + reserved->size() - 1U) && available(*reserved)) {
        return { reserved };
    }
    // A conflicting new LAN cannot evict another interface's reservation.
    // Only newly allocated virtual blocks must also avoid unallocated LANs.
    const auto canAllocate = [&](const service::utils::network::Ipv4Cidr& candidate) {
        return available(candidate) && std::none_of(bridges.begin(), bridges.end(), [&](const auto& other) {
                   return other.target && candidate.overlaps(*other.target);
               });
    };
    if (const auto preferred = service::message::vpn::mappedVirtualCidr(target); preferred && canAllocate(*preferred)) {
        return { preferred };
    }
    if (target.prefix >= pool.prefix) {
        for (std::uint32_t offset = 0; offset < pool.size(); offset += target.size()) {
            const service::utils::network::Ipv4Cidr candidate{ pool.network + offset, target.prefix };
            if (canAllocate(candidate)) {
                return { candidate };
            }
        }
    }
    return { {}, 21010, "没有可用的全局唯一虚拟网段" };
}

// enabled is the administrator's intent. Only runtime status and last_error
// change during suspension, so the virtual reservation survives loss of a
// lease, a link or an entire interface. All allocations share the same lock.
ruvia::task<common::Result<bool>> syncEdgeBridgeRoutes(ruvia::db_transaction& db, std::string_view peerId, std::string_view networkId, std::string_view edgeNodeId, std::string_view actorId, service::common::UuidV7State& uuidState, SyncOrigin origin) {
    using Resource = service::entities::EdgeNodeResourceEntity;
    using Route = service::entities::VpnRouteEntity;
    auto bridgeQuery = db.template repository<Resource>().query_builder();
    bridgeQuery.select({ Resource::column<"resource_key">().select(), Resource::column<"device">().select(), Resource::column<"address_mode">().select(), Resource::column<"is_up">().select(), Resource::column<"ipv4">().select(), Resource::column<"prefix_length">().select() })
        .where(Resource::column<"node_id">() == edgeNodeId)
        .and_where(Resource::column<"kind">() == "network")
        .and_where(Resource::column<"is_bridge">().is_true())
        .order_by(Resource::column<"resource_key">().asc());
    const auto bridgeRows = co_await bridgeQuery.get_many();
    std::vector<BridgeRecord> bridges;
    bridges.reserve(bridgeRows.size());
    bool hasTarget = false;
    for (const auto& row : bridgeRows) {
        const auto bridge = bridgeRecord(row);
        if (!bridge.lanInterface.empty()) {
            bridges.push_back(bridge);
            hasTarget |= bridge.target.has_value();
        }
    }
    if (!hasTarget && origin == SyncOrigin::Manual) {
        co_return service::common::err(21008, "EdgeNode 尚未上报可映射的私有桥接 LAN 网段", 409);
    }

    auto currentQuery = db.template repository<Route>().query_builder();
    currentQuery.select({ Route::column<"id">().select(), Route::column<"lan_interface">().select(), Route::column<"target_cidr">().select(), Route::column<"virtual_cidr">().select(), Route::column<"enabled">().select(), Route::column<"status">().select(), Route::column<"last_error">().select() })
        .where(Route::column<"edge_peer_id">() == peerId);
    const auto current = co_await currentQuery.get_many();
    for (const auto& route : current) {
        const auto& name = route.get<"lan_interface">();
        const auto match = std::find_if(bridges.begin(), bridges.end(), [&](const auto& bridge) {
            return !bridge.existing && bridge.lanInterface == name;
        });
        if (match == bridges.end()) {
            bridges.push_back({ name, {}, "未上报桥接 LAN 接口", &route });
        } else {
            match->existing = &route;
        }
    }

    std::vector<Allocation> allocations;
    if (hasTarget) {
        auto othersQuery = db.template repository<Route>().query_builder();
        othersQuery.select({ Route::column<"target_cidr">().select(), Route::column<"virtual_cidr">().select() })
            .where(Route::column<"edge_peer_id">() != peerId);
        const auto others = co_await othersQuery.get_many();
        allocations.reserve(others.size() + bridges.size());
        const auto reserve = [&](const Route& row, const Route* existing) {
            allocations.push_back({ existing, service::utils::network::parseCidr(row.get<"target_cidr">(), 1, 30), service::utils::network::parseCidr(row.get<"virtual_cidr">(), 1, 30) });
        };
        for (const auto& row : others) {
            reserve(row, nullptr);
        }
        for (const auto& row : current) {
            reserve(row, &row);
        }
    }

    bool changed = false;
    for (const auto& bridge : bridges) {
        const auto* existing = bridge.existing;
        if (existing && !existing->get<"enabled">()) {
            continue;
        }
        const auto mapping = planMapping(bridge, bridges, allocations);
        if (!mapping.virtualNetwork) {
            if (mapping.errorCode && origin == SyncOrigin::Manual) {
                co_return service::common::err(mapping.errorCode, mapping.reason, 409);
            }
            if (existing && existing->get<"status">() == "disabled" && existing->get<"last_error">() == mapping.reason) {
                continue;
            }
            if (mapping.errorCode) {
                LOG_WARN << "VPN node " << edgeNodeId << " bridge " << bridge.lanInterface << ": " << mapping.errorCode << " " << mapping.reason;
            }
            if (existing) {
                auto suspend = db.template repository<Route>().update_builder();
                suspend.set(Route::column<"status">().set("disabled"))
                    .set(Route::column<"last_error">().set(mapping.reason))
                    .set(Route::column<"updated_at">().set_now())
                    .where(Route::column<"id">() == existing->get<"id">())
                    .and_where(Route::column<"enabled">().is_true());
                changed |= (co_await suspend.execute()).affected_rows() != 0;
            }
            continue;
        }
        const auto targetCidr = bridge.target->text();
        const auto virtualCidr = mapping.virtualNetwork->text();
        if (existing) {
            if (existing->get<"status">() != "disabled" && existing->get<"target_cidr">() == targetCidr && existing->get<"virtual_cidr">() == virtualCidr) {
                continue;
            }
            auto update = db.template repository<Route>().update_builder();
            update.set(Route::column<"target_cidr">().set(targetCidr))
                .set(Route::column<"virtual_cidr">().set(virtualCidr))
                .set(Route::column<"status">().set("active"))
                .set(Route::column<"last_error">().set(""))
                .set(Route::column<"updated_at">().set_now())
                .where(Route::column<"id">() == existing->get<"id">())
                .and_where(Route::column<"enabled">().is_true());
            changed |= (co_await update.execute()).affected_rows() != 0;
            for (auto& route : allocations) {
                if (route.existing == existing) {
                    route.target = bridge.target;
                    route.virtualNetwork = mapping.virtualNetwork;
                    break;
                }
            }
        } else {
            const auto id = service::infra::nextUuidV7(uuidState);
            const std::array<std::string_view, 11> routeColumns{ Route::column<"id">().name(), Route::column<"network_id">().name(), Route::column<"edge_peer_id">().name(), Route::column<"lan_interface">().name(), Route::column<"target_cidr">().name(), Route::column<"virtual_cidr">().name(), Route::column<"mode">().name(), Route::column<"nat_mode">().name(), Route::column<"enabled">().name(), Route::column<"status">().name(), Route::column<"created_by">().name() };
            auto routeBuilder = db.template repository<Route>().insert_builder();
            ruvia::db_values_builder routeValues(routeColumns);
            routeValues.row({ (ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(networkId)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(bridge.lanInterface), ruvia::db_expr::value(targetCidr), ruvia::db_expr::value(virtualCidr), ruvia::db_expr::value("nat"), ruvia::db_expr::value("masquerade"), ruvia::db_expr::value(true), ruvia::db_expr::value("active"), actorId.empty() ? ruvia::db_expr::null().cast(ruvia::db_data_type::uuid) : (ruvia::db_expr::value(actorId)).cast(ruvia::db_data_type::uuid) });
            routeBuilder.insert_from(routeColumns, routeValues.query());
            (void)co_await routeBuilder.execute();
            changed = true;
            allocations.push_back({ nullptr, bridge.target, mapping.virtualNetwork });
        }
    }
    co_return changed;
}

} // namespace

ruvia::task<common::Result<void>> syncEdgeRoutes(ruvia::context& context, const service::message::vpn::EdgeRouteSync& request) {
    using Peer = service::entities::VpnPeerEntity;
    using Network = service::entities::VpnNetworkEntity;
    using Node = service::entities::EdgeNodeEntity;
    const auto sync = [&context, &request](ruvia::db_transaction& transaction) -> ruvia::task<common::Result<bool>> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
        auto current = transaction.repository<Peer>().query_builder("p");
        current.select({ Peer::column<"id">("p").select() })
            .where(Peer::column<"id">("p") == request.peerId)
            .and_where(Peer::column<"network_id">("p") == request.networkId)
            .and_where(Peer::column<"edge_node_id">("p") == request.edgeNodeId)
            .and_where(Peer::column<"peer_type">("p") == "edge")
            .and_where(Peer::column<"release_id">("p").is_null())
            .lock({ .mode_ = ruvia::db_row_lock::update });
        if (request.registration) {
            // The capability projector locks this same node before replacing
            // the bridge inventory. An event consumed while the peer was
            // staged need not be replayed: key, LAN and activation now commit together.
            const auto capability = Node::column<"capability">("e").to_expr();
            const auto supported = ruvia::pg_expr::json_path_text(capability, { "vpn", "supportsVpn" }) == "true";
            const auto reportedKey = ruvia::pg_expr::json_path_text(capability, { "vpn", "publicKey" });
            const auto key = ruvia::db_expr::case_when({ { supported, reportedKey } }, ruvia::db_expr::value(""));
            current.join<Node>(ruvia::db_join_type::inner, "e", Node::column<"id">("e") == Peer::column<"edge_node_id">("p"))
                .join<Network>(ruvia::db_join_type::inner, "n", Network::column<"id">("n") == Peer::column<"network_id">("p"))
                .add_select({ { "public_key", ruvia::db_expr::coalesce({ key, ruvia::db_expr::value("") }) } })
                .and_where(Node::column<"enrollment_status">("e") == "approved")
                .and_where(Network::column<"status">("n") == "enabled")
                .and_where(Network::column<"deleted_at">("n").is_null())
                .and_where(Peer::column<"status">("p") == "revoked")
                .and_where(Peer::column<"config_revision">("p") == request.registration->revision);
        } else {
            current.and_where(Peer::column<"status">("p") != "revoked");
        }
        auto peer = co_await current.get_first();
        if (!peer) {
            co_return service::common::err(21003, "VPN Peer、网络或节点资格已变更", 409);
        }
        const auto mapped = co_await syncEdgeBridgeRoutes(transaction, request.peerId, request.networkId, request.edgeNodeId, request.actorId, context.worker_state<service::common::UuidV7State>(), SyncOrigin::Manual);
        if (!mapped) {
            co_return common::err(mapped.error());
        }
        auto reserve = transaction.repository<Peer>().update_builder();
        reserve.set(Peer::column<"config_revision">().increment(1))
            .set(Peer::column<"config_pending_by">().set(request.actorId))
            .set(Peer::column<"updated_at">().set_now())
            .where(Peer::column<"id">() == request.peerId);
        if (request.registration) {
            const auto& key = peer->get<"public_key">();
            const bool valid = service::common::wireguard::validManagedKey(key);
            reserve.set(Peer::column<"name">().set(request.registration->name))
                .set(Peer::column<"allowed_routes">().set(ruvia::db_expr::value(request.registration->allowedRoutesJson).cast(ruvia::db_data_type::jsonb)))
                .set(Peer::column<"public_key">().set(valid ? std::string_view(key) : std::string_view{}))
                .set(Peer::column<"status">().set(valid ? "active" : "pending"))
                .set(Peer::column<"revoked_at">().set_null());
        }
        (void)co_await reserve.execute();
        co_return *mapped || request.registration.has_value();
    };
    const auto notify = [&](bool changed) {
        if (changed) {
            common::changed(context, message::live::topic::kVpn, request.networkId);
        } else {
            common::changed(context, message::live::topic::kEdge, request.edgeNodeId);
        }
    };
    const auto changed = co_await infra::database::commitOrRecover(infra::database::onRow<Peer>(context, request.peerId), sync, [&](bool mapped) {
        common::changed(context, message::vpn::kHubReleaseTopic);
        notify(mapped);
    });
    if (!changed) {
        co_return common::err(changed.error());
    }
    notify(*changed);
    co_return common::Result<void>{};
}

ruvia::task<std::vector<std::string>> activateEdgePeers(ruvia::web_worker_context& context, std::string_view nodeId, std::string_view publicKey, std::string_view sessionEpoch) {
    using PeerRow = service::entities::VpnPeerEntity;
    using Network = service::entities::VpnNetworkEntity;
    using Node = service::entities::EdgeNodeEntity;
    std::vector<std::string> networks;
    const auto activatePeers = [&context, nodeId, publicKey, sessionEpoch, &networks](ruvia::db_transaction& transaction) -> ruvia::task<std::vector<std::string>> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
        // Lock the inventory and eligible peers together. Even a retry from
        // this session can predate a key rotation or revocation.
        const auto capability = Node::column<"capability">("e").to_expr();
        ruvia::db_query networkOwner;
        networkOwner.select(Network::column<"created_by">("n").to_expr().cast(ruvia::db_data_type::text))
            .from(Network::table_name(), "n")
            .where(Network::column<"id">("n") == PeerRow::column<"network_id">("p"));
        auto eligible = transaction.template repository<PeerRow>().query_builder("p");
        eligible.select({
                            PeerRow::column<"id">("p").select(),
                            PeerRow::column<"network_id">("p").select(),
                            PeerRow::column<"public_key">("p").select(),
                            PeerRow::column<"status">("p").select(),
                            { "created_by", ruvia::db_expr::subquery(networkOwner) },
                        })
            .template join<Node>(ruvia::db_join_type::inner, "e", Node::column<"id">("e") == PeerRow::column<"edge_node_id">("p"))
            .where(PeerRow::column<"peer_type">("p") == "edge")
            .and_where(PeerRow::column<"edge_node_id">("p") == nodeId)
            .and_where((PeerRow::column<"status">("p") != "revoked") || PeerRow::column<"revoked_at">("p").is_not_null())
            .and_where(Node::column<"enrollment_status">("e") == "approved")
            .and_where(ruvia::pg_expr::json_text_equals(capability, "reportEpoch", sessionEpoch))
            .and_where(ruvia::pg_expr::json_path_text(capability, { "vpn", "supportsVpn" }) == "true")
            .and_where(ruvia::pg_expr::json_path_text(capability, { "vpn", "publicKey" }) == ruvia::db_expr::value(publicKey))
            .lock({ .mode_ = ruvia::db_row_lock::update });
        auto rows = co_await eligible.template get_many<persistence::ActivatedEdgePeer>();
        std::vector<std::string> ids;
        ids.reserve(rows.size());
        for (auto& row : rows) {
            if (row.template get<"status">() == "revoked") {
                // Recover a stop lost with the previous connection. Never
                // reactivate its key or bridge mappings from a capability.
                ids.push_back(std::move(row).template take<"id">());
                continue;
            }
            const auto& id = row.template get<"id">();
            const bool activatePeer = row.template get<"public_key">() != publicKey || row.template get<"status">() != "active";
            if (activatePeer) {
                auto activate = transaction.template repository<PeerRow>().update_builder();
                activate.set(PeerRow::column<"public_key">().set(publicKey))
                    .set(PeerRow::column<"status">().set("active"))
                    .set(PeerRow::column<"updated_at">().set_now())
                    .where(PeerRow::column<"id">() == id);
                (void)co_await activate.execute();
            }
            const auto owner = row.template is_null<"created_by">() ? std::string_view{} : std::string_view(row.template get<"created_by">());
            const auto routesChanged = co_await syncEdgeBridgeRoutes(transaction, id, row.template get<"network_id">(), nodeId, owner, context.template worker_state<service::common::UuidV7State>(), SyncOrigin::Capability);
            if (!routesChanged) {
                LOG_WARN << "VPN node " << nodeId << " capability route sync failed: " << routesChanged.error().message;
            }
            if (activatePeer || (routesChanged && *routesChanged)) {
                networks.push_back(std::move(row).template take<"network_id">());
            }
            // Dispatch or Hub application can still be outstanding after a commit.
            ids.push_back(std::move(row).template take<"id">());
        }
        co_return ids;
    };
    co_return co_await infra::database::commitAndNotify(infra::database::onLock(context, message::lock::kVpnAddressAllocation), activatePeers, [&](const std::vector<std::string>&) {
        if (!networks.empty()) {
            common::changed(context, message::live::topic::kVpn, message::live::joinIds(networks));
        }
    });
}

} // namespace service::vpn::routes
