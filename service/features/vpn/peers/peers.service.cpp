#include "service/features/vpn/peers/peers.service.h"

#include <algorithm>
#include <cstddef>
#include <limits>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/blocking_pool.h>
#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/web_worker.h>

#include "service/common/message_vpn.h"
#include "service/common/vpn.entity.h"
#include "service/common/wireguard.h"
#include "service/features/live/live.service.h"
#include "service/features/vpn/firewall/firewall.transport.h"
#include "service/features/vpn/identity/identity.service.h"
#include "service/features/vpn/peers/peers.entity.h"
#include "service/features/vpn/vpn.entity.h"
#include "service/features/vpn/wireguard/wireguard.transport.h"
#include "service/utils/network.h"
#include "service/utils/redis.h"

namespace service::vpn::peers {

namespace {

ruvia::task<std::vector<persistence::DeadlineSnapshot>> querySessionDeadlines(
    const ruvia::redis_executor& executor,
    const std::vector<std::string>& clientPeerIds
) {
    std::vector<persistence::DeadlineSnapshot> snapshots;
    if (clientPeerIds.empty()) {
        co_return snapshots;
    }
    static const ruvia::redis_script script{ service::message::vpn::kDesktopSessionDeadlineScript };
    const auto replies = co_await service::utils::redis::evalShaPipeline(
        executor,
        script,
        "desktop VPN deadline",
        clientPeerIds.size(),
        [&clientPeerIds](auto& batch, std::string_view sha, std::size_t index) {
            const auto key = service::message::vpn::desktopSessionKey(clientPeerIds[index]);
            const std::string_view keys[]{ key };
            batch.eval_sha(sha, keys, std::span<const std::string_view>{});
        }
    );
    snapshots.reserve(replies.size());
    for (const auto& reply : replies) {
        if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != 2 ||
            reply.array()[0].kind() != ruvia::redis_value::kind_type::integer ||
            reply.array()[1].kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("desktop VPN deadline", reply);
        }
        snapshots.push_back(persistence::DeadlineSnapshot{ reply.array()[0].integer(), reply.array()[1].integer() });
    }
    co_return snapshots;
}

ruvia::task<ruvia::entity_rows<persistence::ActiveHubPeer>> loadActivePeers(ruvia::db_executor database) {
    using Route = service::common::entities::VpnRouteEntity;
    using RouteAccess = service::common::entities::VpnEffectiveRouteAccessEntity;
    using EdgeAccess = service::common::entities::VpnEffectiveEdgeAccessEntity;
    using PeerRow = service::common::entities::VpnPeerEntity;
    using Network = service::common::entities::VpnNetworkEntity;
    ruvia::db_query routes;
    const std::vector<ruvia::db_order_term> routeOrder{
        { Route::column<"virtual_cidr">("r").to_expr() }
    };
    routes
        .select(ruvia::pg_expr::ordered_aggregate("string_agg", { Route::column<"virtual_cidr">("r").to_expr(), ruvia::db_expr::value(", ") }, routeOrder))
        .from(service::common::entities::VpnRouteEntity::table_name(), "r")
        .and_where(Route::column<"edge_peer_id">("r") == PeerRow::column<"id">("p"))
        .and_where(Route::column<"enabled">("r").is_true())
        .and_where(Route::column<"status">("r") == "active");
    ruvia::db_query allowed;
    const std::vector<ruvia::db_order_term> allowedOrder{
        { RouteAccess::column<"virtual_cidr">("access").to_expr() }
    };
    allowed
        .select(ruvia::pg_expr::ordered_aggregate("string_agg", { RouteAccess::column<"virtual_cidr">("access").to_expr(), ruvia::db_expr::value(", ") }, allowedOrder))
        .from(service::common::entities::VpnEffectiveRouteAccessEntity::table_name(), "access")
        .and_where(RouteAccess::column<"peer_id">("access") == PeerRow::column<"id">("p"));
    ruvia::db_query addresses;
    const std::vector<ruvia::db_order_term> addressOrder{
        { EdgeAccess::column<"edge_address">("access").to_expr() }
    };
    addresses
        .select(ruvia::pg_expr::ordered_aggregate("string_agg", { EdgeAccess::column<"edge_address">("access").to_expr(), ruvia::db_expr::value(", ") }, addressOrder))
        .from(service::common::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
        .and_where(EdgeAccess::column<"peer_id">("access") == PeerRow::column<"id">("p"));
    auto peersQueryBuilder = database.repository<service::common::entities::VpnPeerEntity>().query_builder("p");
    peersQueryBuilder.select({ PeerRow::column<"public_key">("p").select(), { "assigned_ipv4", ruvia::db_expr::call("host", { PeerRow::column<"assigned_ipv4">("p").to_expr() }) }, PeerRow::column<"peer_type">("p").select(), { "source_routes", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(routes), ruvia::db_expr::value("") }) }, { "allowed_routes", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(allowed), ruvia::db_expr::value("") }) }, { "edge_addresses", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(addresses), ruvia::db_expr::value("") }) } }).template join<service::common::entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "n", Network::column<"id">("n") == PeerRow::column<"network_id">("p")).and_where(PeerRow::column<"status">("p") == "active").and_where(Network::column<"status">("n") == "enabled").and_where(Network::column<"deleted_at">("n").is_null()).and_where(PeerRow::column<"public_key">("p").to_expr() != ruvia::db_expr::value("")).and_where(PeerRow::column<"client_managed">("p").is_false() || ruvia::db_expr::call("vpn_desktop_user_authorized", { PeerRow::column<"user_id">("p").to_expr() }).is_true()).add_order_by(PeerRow::column<"id">("p").to_expr());
    co_return co_await peersQueryBuilder.get_many<persistence::ActiveHubPeer>();
}

void appendList(std::string_view text, std::vector<std::string>& output) {
    while (!text.empty()) {
        const auto separator = text.find(',');
        auto item = text.substr(0, separator);
        text = separator == std::string_view::npos ? std::string_view{} : text.substr(separator + 1);
        if (!item.empty() && item.front() == ' ') {
            item.remove_prefix(1);
        }
        if (!item.empty()) {
            output.emplace_back(item);
        }
    }
}

} // namespace

ruvia::task<DesktopDemand> desktopDemand(ruvia::db_executor database, ruvia::redis_executor executor) {
    using Access = service::common::entities::VpnEffectiveEdgeAccessEntity;
    using Peer = service::common::entities::VpnPeerEntity;
    auto selectionsBuilder = database.repository<service::common::entities::VpnEffectiveEdgeAccessEntity>().query_builder("access");
    selectionsBuilder.select({ { "edge_peer_id", (Access::column<"edge_peer_id">("access").to_expr()).cast(ruvia::db_data_type::text) }, { "peer_id", (Access::column<"peer_id">("access").to_expr()).cast(ruvia::db_data_type::text) } }).join<service::common::entities::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", Peer::column<"id">("peer") == Access::column<"peer_id">("access")).and_where(Peer::column<"client_managed">("peer").is_true()).and_where(Peer::column<"peer_type">("peer") == "windows");
    const auto rows = co_await selectionsBuilder.get_many();
    std::vector<std::string> uniqueClientIds;
    std::unordered_set<std::string_view> seenClientIds;
    for (const auto& row : rows) {
        const auto& clientPeerId = row.get<"peer_id">();
        if (seenClientIds.insert(clientPeerId).second) {
            uniqueClientIds.push_back(clientPeerId);
        }
    }
    const auto snapshots = co_await querySessionDeadlines(executor, uniqueClientIds);
    DesktopDemand demand;
    std::unordered_set<std::string_view> activeClients;
    for (std::size_t index = 0; index < uniqueClientIds.size(); ++index) {
        const auto& snapshot = snapshots[index];
        if (snapshot.deadlineMs > snapshot.redisNowMs) {
            activeClients.insert(uniqueClientIds[index]);
            demand.nextExpiryMs = demand.nextExpiryMs ? std::min(*demand.nextExpiryMs, snapshot.deadlineMs) : snapshot.deadlineMs;
        }
    }
    for (const auto& row : rows) {
        if (!row.is_null<"edge_peer_id">() && activeClients.contains(row.get<"peer_id">())) {
            demand.edgePeers.insert(row.get<"edge_peer_id">());
        }
    }
    co_return demand;
}

template <typename Context>
ruvia::task<std::optional<std::int64_t>> reclaimUnusedPeers(Context& context) {
    using Peer = service::common::entities::VpnPeerEntity;
    const auto updatedIdleMs = (ruvia::db_expr::call(
                                    "floor",
                                    { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::now() - ruvia::db_expr::column(Peer::column<"updated_at">().name()))) * 1000 }
                                ))
                                   .cast(ruvia::db_data_type::big_int);
    auto staleEdgeBuilder = db(context).template repository<service::common::entities::VpnPeerEntity>().delete_builder();
    staleEdgeBuilder
        .where(ruvia::db_expr::column(Peer::column<"peer_type">().name()) == ruvia::db_expr::value("edge"))
        .and_where(ruvia::db_expr::column(Peer::column<"status">().name()) == ruvia::db_expr::value("revoked"))
        .and_where(updatedIdleMs >= ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs));
    if ((co_await staleEdgeBuilder.execute()).affected_rows() > 0) {
        co_await service::live::notifyOutboxIfWorker(context);
    }

    const auto handshakeIdleMs = (ruvia::db_expr::call(
                                      "floor",
                                      { ruvia::pg_expr::extract(
                                            ruvia::pg_date_part::epoch,
                                            ruvia::db_expr::now() - ruvia::db_expr::coalesce({ ruvia::db_expr::column(Peer::column<"last_handshake_at">().name()), ruvia::db_expr::column(Peer::column<"updated_at">().name()) })
                                        ) *
                                        1000 }
                                  ))
                                     .cast(ruvia::db_data_type::big_int);
    auto peersBuilder = db(context).template repository<service::common::entities::VpnPeerEntity>().query_builder();
    peersBuilder
        .select({ { "id", (ruvia::db_expr::column(Peer::column<"id">().name())).cast(ruvia::db_data_type::text) }, { "updated_idle_ms", updatedIdleMs }, { "handshake_idle_ms", handshakeIdleMs }, { "has_handshake", ruvia::db_expr::column(Peer::column<"last_handshake_at">().name()).is_not_null() } })
        .where(ruvia::db_expr::column(Peer::column<"peer_type">().name()) == ruvia::db_expr::value("windows"))
        .and_where(ruvia::db_expr::column(Peer::column<"client_managed">().name()).is_true())
        .and_where(ruvia::db_expr::column(Peer::column<"status">().name()) != ruvia::db_expr::value("revoked"));
    auto rows = co_await peersBuilder.template get_many<persistence::DesktopPeerIdle>();
    if (rows.empty()) {
        co_return std::nullopt;
    }
    std::vector<std::string> peerIds;
    peerIds.reserve(rows.size());
    for (auto& row : rows) {
        peerIds.push_back(std::move(row).template take<"id">());
    }
    const auto snapshots = co_await querySessionDeadlines(redis(context), peerIds);

    std::optional<std::int64_t> nextExpiryMs;
    std::vector<std::string_view> expiredPeerIds;
    constexpr std::int64_t kHandshakeGraceMs = service::message::vpn::kDesktopSessionLeaseMs * 4;
    for (std::size_t index = 0; index < rows.size(); ++index) {
        const auto& row = rows[index];
        const auto& snapshot = snapshots[index];
        if (snapshot.deadlineMs > snapshot.redisNowMs) {
            nextExpiryMs = nextExpiryMs ? std::min(*nextExpiryMs, snapshot.deadlineMs) : snapshot.deadlineMs;
            continue;
        }
        const auto updatedIdle = row.template get<"updated_idle_ms">();
        const auto handshakeIdle = row.template get<"handshake_idle_ms">();
        const bool hasHandshake = row.template get<"has_handshake">();
        const auto updatedRemaining = service::message::vpn::kDesktopSessionLeaseMs - std::max<std::int64_t>(0, updatedIdle);
        const auto handshakeRemaining = hasHandshake ? kHandshakeGraceMs - std::max<std::int64_t>(0, handshakeIdle) : std::int64_t{ 0 };
        const auto remainingMs = std::max(updatedRemaining, handshakeRemaining);
        if (remainingMs <= 0) {
            expiredPeerIds.push_back(peerIds[index]);
        } else {
            const auto expiryMs = snapshot.redisNowMs + remainingMs;
            nextExpiryMs = nextExpiryMs ? std::min(*nextExpiryMs, expiryMs) : expiryMs;
        }
    }
    if (!expiredPeerIds.empty()) {
        auto revokeBuilder = db(context).template repository<service::common::entities::VpnPeerEntity>().update_builder();
        revokeBuilder
            .set(Peer::column<"status">().set("revoked"))
            .set(Peer::column<"revoked_at">().set_now())
            .set(Peer::column<"updated_at">().set_now())
            .where(Peer::column<"id">().in(expiredPeerIds))
            .and_where(ruvia::db_expr::column(Peer::column<"status">().name()) != ruvia::db_expr::value("revoked"));
        (void)co_await revokeBuilder.execute();
        co_await service::live::notifyOutboxIfWorker(context);
    }
    co_return nextExpiryMs;
}

template <typename Context>
ruvia::task<void> updatePeerHandshakes(
    Context& context,
    const std::unordered_map<std::string, std::uint64_t>& handshakes
) {
    using PeerRow = service::common::entities::VpnPeerEntity;
    const auto publicKeyCol = PeerRow::column<"public_key">();
    std::vector<ruvia::db_case_branch> branches;
    std::vector<std::string_view> publicKeys;
    branches.reserve(handshakes.size());
    publicKeys.reserve(handshakes.size());
    for (const auto& [publicKey, seconds] : handshakes) {
        if (seconds == 0 || seconds > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
            continue;
        }
        const auto timestamp =
            ruvia::db_expr::call("to_timestamp", { (ruvia::db_expr::value(static_cast<std::int64_t>(seconds))).cast(ruvia::db_data_type::double_) });
        branches.push_back({ publicKeyCol == publicKey, timestamp });
        publicKeys.push_back(publicKey);
    }
    if (branches.empty()) {
        co_return;
    }
    const auto targetTimestamp = ruvia::db_expr::case_when(branches);
    const auto handshakeCol = ruvia::db_expr::column(PeerRow::column<"last_handshake_at">().name());
    auto handshakeBuilder = db(context).template repository<service::common::entities::VpnPeerEntity>().update_builder();
    handshakeBuilder
        .set(PeerRow::column<"last_handshake_at">().set(targetTimestamp))
        .set(PeerRow::column<"updated_at">().set_now())
        .where(publicKeyCol.in(publicKeys))
        .and_where(ruvia::db_expr::column(PeerRow::column<"status">().name()) == ruvia::db_expr::value("active"))
        .and_where(handshakeCol.is_null() || handshakeCol < targetTimestamp);
    if ((co_await handshakeBuilder.execute()).affected_rows() > 0) {
        co_await service::live::notifyOutboxIfWorker(context);
    }
}

template <typename Context>
ruvia::task<wireguard::RuntimeStatus> applyHub(Context& context, const wireguard::HubConfig& fallback, ruvia::stop_token stop) {
    const auto config = co_await VpnHubKeyService::loadOrInitialize(context, fallback);
    if (!config) {
        co_return wireguard::RuntimeStatus{ .supported = true,
                                            .configured = false,
                                            .code = "hub_config_missing",
                                            .message = "WireGuard Hub 配置尚未初始化",
                                            .peerCount = 0 };
    }
    auto result = (co_await ruvia::run_blocking_joined(
                       context.worker(),
                       [hubConfig = *config]() {
                           return wireguard::controller().configure(hubConfig);
                       },
                       { .stop_token_ = stop }
                   ))
                      .take_value();
    if (!result.configured) {
        co_return result;
    }
    const ruvia::entity_rows<persistence::ActiveHubPeer> peers = co_await loadActivePeers(db(context));
    // Only managed keys are granted Hub access: an all-zero key can never
    // complete a handshake and would only hold an address and its routes.
    const auto grantable = [](const persistence::ActiveHubPeer& peer) {
        return service::common::wireguard::validManagedKey(peer.get<"public_key">()) && service::utils::network::parseIpv4(peer.get<"assigned_ipv4">());
    };
    std::unordered_set<std::string> expected;
    std::vector<firewall::ClientAccess> clients;
    std::vector<wireguard::Peer> configured;
    std::vector<std::string> expectedRoutes;
    for (const auto& record : peers) {
        if (!grantable(record)) {
            continue;
        }
        expected.insert(record.get<"public_key">());
        wireguard::Peer peer;
        peer.publicKey = record.get<"public_key">();
        peer.allowedIps.emplace_back(record.get<"assigned_ipv4">() + "/32");
        if (record.get<"peer_type">() == "edge") {
            firewall::ClientAccess client{ .assignedIpv4 = record.get<"assigned_ipv4">() };
            appendList(record.get<"source_routes">(), client.sourceRoutes);
            peer.allowedIps.insert(peer.allowedIps.end(), client.sourceRoutes.begin(), client.sourceRoutes.end());
            appendList(record.get<"allowed_routes">(), client.allowedRoutes);
            clients.push_back(std::move(client));
        } else if (record.get<"peer_type">() == "windows") {
            firewall::ClientAccess client{ .assignedIpv4 = record.get<"assigned_ipv4">() };
            appendList(record.get<"allowed_routes">(), client.allowedRoutes);
            appendList(record.get<"edge_addresses">(), client.edgeAddresses);
            clients.push_back(std::move(client));
        }
        expectedRoutes.insert(expectedRoutes.end(), peer.allowedIps.begin(), peer.allowedIps.end());
        configured.push_back(std::move(peer));
    }

    struct HubApplyOutcome final {
        wireguard::RuntimeStatus status;
        std::optional<std::unordered_map<std::string, std::uint64_t>> handshakes;
    };

    auto outcome = (co_await ruvia::run_blocking_joined(
                        context.worker(),
                        [hubConfig = *config,
                         expected = std::move(expected),
                         clients = std::move(clients),
                         configured = std::move(configured),
                         expectedRoutes = std::move(expectedRoutes),
                         initialStatus = std::move(result)]() mutable -> HubApplyOutcome {
                            auto& controller = wireguard::controller();
                            // Remove obsolete keys before assigning a recycled address to a new peer.
                            // A failed inventory or removal must not grant access to a stale key.
                            const auto currentPeers = controller.peerKeys(hubConfig);
                            if (!currentPeers) {
                                return { wireguard::RuntimeStatus{ .supported = true,
                                                                   .configured = false,
                                                                   .code = "peer_inventory_failed",
                                                                   .message = "Unable to read WireGuard peers before reconciliation" },
                                         std::nullopt };
                            }
                            for (const auto& publicKey : *currentPeers) {
                                if (!expected.contains(publicKey)) {
                                    const auto removed = controller.removePeer(hubConfig, publicKey);
                                    if (!removed.configured) {
                                        return { removed, std::nullopt };
                                    }
                                }
                            }

                            const auto firewallResult = firewall::apply(hubConfig.interfaceName, clients);
                            if (!firewallResult.configured) {
                                return { wireguard::RuntimeStatus{ .supported = true,
                                                                   .configured = false,
                                                                   .code = "firewall_configure_failed",
                                                                   .message = firewallResult.message,
                                                                   .peerCount = 0 },
                                         std::nullopt };
                            }
                            // Install the new address permissions before enabling its new key.
                            // Recycled addresses must never inherit a previous client's firewall access.
                            std::size_t configuredPeers = 0;
                            for (const auto& peer : configured) {
                                const auto peerResult = controller.upsertPeer(hubConfig, peer);
                                if (!peerResult.configured) {
                                    return { peerResult, std::nullopt };
                                }
                                ++configuredPeers;
                            }
                            const auto routeResult = controller.reconcileRoutes(hubConfig, expectedRoutes);
                            if (!routeResult.configured) {
                                return { routeResult, std::nullopt };
                            }
                            initialStatus.peerCount = configuredPeers;
                            initialStatus.message = "WireGuard hub is configured";
                            return { std::move(initialStatus), controller.peerHandshakes(hubConfig) };
                        },
                        { .stop_token_ = stop }
                    ))
                       .take_value();
    if (!outcome.status.configured) {
        co_return outcome.status;
    }
    if (outcome.handshakes) {
        co_await updatePeerHandshakes(context, *outcome.handshakes);
    }
    co_return outcome.status;
}

template ruvia::task<std::optional<std::int64_t>> reclaimUnusedPeers(ruvia::context&);
template ruvia::task<std::optional<std::int64_t>> reclaimUnusedPeers(ruvia::web_worker_context&);

template ruvia::task<void> updatePeerHandshakes(ruvia::context&, const std::unordered_map<std::string, std::uint64_t>&);
template ruvia::task<void> updatePeerHandshakes(ruvia::web_worker_context&, const std::unordered_map<std::string, std::uint64_t>&);

template ruvia::task<wireguard::RuntimeStatus> applyHub(ruvia::context&, const wireguard::HubConfig&, ruvia::stop_token);
template ruvia::task<wireguard::RuntimeStatus> applyHub(ruvia::web_worker_context&, const wireguard::HubConfig&, ruvia::stop_token);

} // namespace service::vpn::peers
