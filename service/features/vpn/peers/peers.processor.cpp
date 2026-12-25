#include "service/features/vpn/peers/peers.processor.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <limits>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/blocking_pool.h>
#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/entities/vpn.entity.h"
#include "service/features/vpn/firewall/firewall.transport.h"
#include "service/features/vpn/identity/identity.processor.h"
#include "service/features/vpn/peers/peers.entity.h"
#include "service/features/vpn/wireguard/wireguard.transport.h"
#include "service/infra/database/commit.h"
#include "service/infra/redis/commands.h"
#include "service/utils/network.h"

namespace service::vpn::peers {

namespace {

struct DeadlineSnapshot final {
    std::int64_t redisNowMs{};
    std::int64_t deadlineMs{};
};

ruvia::task<std::vector<DeadlineSnapshot>> querySessionDeadlines(
    const ruvia::redis_executor& executor,
    const std::vector<std::string>& clientPeerIds
) {
    std::vector<DeadlineSnapshot> snapshots;
    if (clientPeerIds.empty()) {
        co_return snapshots;
    }
    static const ruvia::redis_script script{ persistence::kDesktopSessionDeadlineScript };
    const auto replies = co_await service::infra::redis::evalShaPipeline(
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
            service::infra::redis::throwReplyError("desktop VPN deadline", reply);
        }
        snapshots.push_back({ reply.array()[0].integer(), reply.array()[1].integer() });
    }
    co_return snapshots;
}

ruvia::task<ruvia::entity_rows<persistence::ActiveHubPeer>> loadActivePeers(ruvia::db_executor database) {
    using Route = service::entities::VpnRouteEntity;
    using RouteAccess = service::entities::VpnEffectiveRouteAccessEntity;
    using EdgeAccess = service::entities::VpnEffectiveEdgeAccessEntity;
    using PeerRow = service::entities::VpnPeerEntity;
    using Network = service::entities::VpnNetworkEntity;
    ruvia::db_query routes;
    const std::vector<ruvia::db_order_term> routeOrder{
        { Route::column<"virtual_cidr">("r").to_expr() }
    };
    routes
        .select(ruvia::pg_expr::ordered_aggregate("string_agg", { Route::column<"virtual_cidr">("r").to_expr(), ruvia::db_expr::value(", ") }, routeOrder))
        .from(service::entities::VpnRouteEntity::table_name(), "r")
        .and_where(Route::column<"edge_peer_id">("r") == PeerRow::column<"id">("p"))
        .and_where(Route::column<"enabled">("r").is_true())
        .and_where(Route::column<"status">("r") == "active");
    ruvia::db_query allowed;
    const std::vector<ruvia::db_order_term> allowedOrder{
        { RouteAccess::column<"virtual_cidr">("access").to_expr() }
    };
    allowed
        .select(ruvia::pg_expr::ordered_aggregate("string_agg", { RouteAccess::column<"virtual_cidr">("access").to_expr(), ruvia::db_expr::value(", ") }, allowedOrder))
        .from(service::entities::VpnEffectiveRouteAccessEntity::table_name(), "access")
        .and_where(RouteAccess::column<"peer_id">("access") == PeerRow::column<"id">("p"));
    ruvia::db_query addresses;
    const std::vector<ruvia::db_order_term> addressOrder{
        { EdgeAccess::column<"edge_address">("access").to_expr() }
    };
    addresses
        .select(ruvia::pg_expr::ordered_aggregate("string_agg", { EdgeAccess::column<"edge_address">("access").to_expr(), ruvia::db_expr::value(", ") }, addressOrder))
        .from(service::entities::VpnEffectiveEdgeAccessEntity::table_name(), "access")
        .and_where(EdgeAccess::column<"peer_id">("access") == PeerRow::column<"id">("p"));
    auto peersQueryBuilder = database.repository<service::entities::VpnPeerEntity>().query_builder("p");
    peersQueryBuilder.select({ PeerRow::column<"public_key">("p").select(), { "assigned_ipv4", ruvia::db_expr::call("host", { PeerRow::column<"assigned_ipv4">("p").to_expr() }) }, PeerRow::column<"peer_type">("p").select(), { "source_routes", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(routes), ruvia::db_expr::value("") }) }, { "allowed_routes", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(allowed), ruvia::db_expr::value("") }) }, { "edge_addresses", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(addresses), ruvia::db_expr::value("") }) } }).template join<service::entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "n", Network::column<"id">("n") == PeerRow::column<"network_id">("p")).and_where(PeerRow::column<"status">("p") == "active").and_where(Network::column<"status">("n") == "enabled").and_where(Network::column<"deleted_at">("n").is_null()).and_where(PeerRow::column<"public_key">("p").to_expr() != ruvia::db_expr::value("")).and_where(PeerRow::column<"client_managed">("p").is_false() || ruvia::db_expr::call("vpn_desktop_user_authorized", { PeerRow::column<"user_id">("p").to_expr() }).is_true()).add_order_by(PeerRow::column<"id">("p").to_expr());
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

using Clock = std::chrono::steady_clock;
using Peer = service::entities::VpnPeerEntity;

ruvia::db_expr idleMilliseconds(const ruvia::db_expr& since) {
    const auto age = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::db_expr::now() - since);
    return ruvia::db_expr::call("floor", { age * 1000 }).cast(ruvia::db_data_type::big_int);
}

ruvia::db_expr handshakeIdle() {
    return idleMilliseconds(ruvia::db_expr::coalesce({ Peer::column<"last_handshake_at">().to_expr(), Peer::column<"updated_at">().to_expr() }));
}

// 临时预留没有可撤销的内核密钥。无论启动恢复还是预留到期，删除与读取剩余
// 预留的最早截止都受地址分配锁保护；正式撤销的身份和待投递版本不参与回收。
template <typename Context>
ruvia::task<common::Result<Clock::time_point>> reclaimExpired(Context& context, const std::vector<std::string_view>& expiredPeerIds, Clock::time_point snapshotEnd) {
    struct Changes final {
        std::vector<std::string> nodes;
        std::vector<std::string> desktops;
        Clock::time_point next{ Clock::time_point::max() };
    };

    const auto sampledAt = Clock::now();
    const auto staged = (Peer::column<"peer_type">() == "edge") &&
        (Peer::column<"status">() == "revoked") && Peer::column<"revoked_at">().is_null() &&
        Peer::column<"release_id">().is_null();
    const auto idle = idleMilliseconds(Peer::column<"updated_at">().to_expr());
    const auto nextReservation = [&](auto& source) -> ruvia::task<Clock::time_point> {
        auto oldest = source.template repository<Peer>().query_builder();
        oldest.select({ { "idle_ms", idle } }).where(staged).order_by(Peer::column<"updated_at">().asc()).limit(1);
        const auto age = co_await oldest.template get_scalar<std::int64_t>();
        co_return age ? sampledAt + std::chrono::milliseconds(message::vpn::kEdgeReservationMs - *age) : Clock::time_point::max();
    };
    if (expiredPeerIds.empty()) {
        // New reservations signal after commit. An empty/read-only pass need
        // not serialize with unrelated address allocation or bridge mapping.
        auto database = db(context);
        const auto next = co_await nextReservation(database);
        if (next > Clock::now()) {
            co_return next;
        }
    }
    const auto sweep = [&](ruvia::db_transaction& transaction) -> ruvia::task<common::Result<Changes>> {
        ruvia::pg_transaction locks(transaction);
        if (!expiredPeerIds.empty()) {
            co_await locks.advisory_lock(service::message::lock::kVpnReconciliation);
        }
        co_await locks.advisory_lock(service::message::lock::kVpnAddressAllocation);
        auto stale = transaction.repository<Peer>().delete_builder();
        stale.where(staged)
            .and_where(idle >= ruvia::db_expr::value(message::vpn::kEdgeReservationMs))
            .returning({ Peer::column<"edge_node_id">().select() });
        Changes result;
        result.nodes = co_await stale.get_scalars<std::string>();
        result.next = co_await nextReservation(transaction);
        if (!expiredPeerIds.empty()) {
            // A concurrent open touches updated_at after obtaining its Redis lease.
            // Never use a snapshot older than a lease to authorize a revocation.
            if (Clock::now() >= snapshotEnd) {
                co_return service::common::err(21005, "VPN desktop lease snapshot expired", 503);
            }
            auto revoke = transaction.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<Peer>().update_builder();
            revoke.set(Peer::column<"status">().set("revoked"))
                .set(Peer::column<"revoked_at">().set_now())
                .set(Peer::column<"updated_at">().set_now())
                .where(Peer::column<"id">().in(expiredPeerIds))
                .and_where(Peer::column<"status">() != "revoked")
                .and_where(idle >= ruvia::db_expr::value(message::vpn::kDesktopSessionLeaseMs))
                .and_where(Peer::column<"last_handshake_at">().is_null() || handshakeIdle() >= ruvia::db_expr::value(message::vpn::kDesktopHandshakeGraceMs))
                .returning({ Peer::column<"id">().select() });
            result.desktops = co_await revoke.get_scalars<std::string>();
        }
        co_return result;
    };
    const auto changes = co_await infra::database::commitAndNotify(infra::database::onLock(context, message::lock::kVpnAddressAllocation), sweep, [&](const Changes& committed) {
        if (!committed.nodes.empty()) {
            common::changed(context, message::live::topic::kEdge, message::live::joinIds(committed.nodes));
        }
        if (!committed.desktops.empty()) {
            common::changed(context, message::live::topic::kVpnDesktop, message::live::joinIds(committed.desktops));
        }
    });
    if (!changes) {
        co_return service::common::err(changes.error());
    }
    co_return changes->next;
}

} // namespace

template <typename Context>
ruvia::task<common::Result<bool>> needsReconciliation(Context& context, HubDeadlines& deadlines) {
    const auto now = Clock::now();
    if (deadlines.reconcileAt <= now) {
        co_return true;
    }
    auto due = deadlines.takeDueLeases(now);
    if (!due.empty()) {
        const auto snapshots = co_await querySessionDeadlines(redis(context), due);
        for (std::size_t index = 0; index < due.size(); ++index) {
            const auto remaining = snapshots[index].deadlineMs - snapshots[index].redisNowMs;
            if (remaining <= 0) {
                co_return true;
            }
            deadlines.addLease(std::move(due[index]), now + std::chrono::milliseconds(remaining));
        }
    }
    if (deadlines.reservationAt <= now) {
        const auto next = co_await reclaimExpired(context, {}, Clock::time_point::max());
        if (!next) {
            co_return service::common::err(next.error());
        }
        deadlines.reservationAt = *next;
    }
    co_return false;
}

template <typename Context>
ruvia::task<common::Result<DesktopDemand>> reclaimUnusedPeers(Context& context) {
    const auto updatedIdleMs = idleMilliseconds(Peer::column<"updated_at">().to_expr());
    const auto handshakeIdleMs = handshakeIdle();
    auto peersBuilder = db(context).template repository<service::entities::VpnPeerEntity>().query_builder();
    peersBuilder
        .select({ { "id", (ruvia::db_expr::column(Peer::column<"id">().name())).cast(ruvia::db_data_type::text) }, { "updated_idle_ms", updatedIdleMs }, { "handshake_idle_ms", handshakeIdleMs }, { "has_handshake", ruvia::db_expr::column(Peer::column<"last_handshake_at">().name()).is_not_null() } })
        .where(ruvia::db_expr::column(Peer::column<"peer_type">().name()) == ruvia::db_expr::value("windows"))
        .and_where(ruvia::db_expr::column(Peer::column<"client_managed">().name()).is_true())
        .and_where(ruvia::db_expr::column(Peer::column<"status">().name()) != ruvia::db_expr::value("revoked"));
    auto rows = co_await peersBuilder.template get_many<persistence::DesktopPeerIdle>();
    std::vector<std::string> peerIds;
    peerIds.reserve(rows.size());
    for (auto& row : rows) {
        peerIds.push_back(std::move(row).template take<"id">());
    }
    // An SSE open touches updated_at after registering its lease. With a
    // snapshot younger than one lease, the SQL idle predicate therefore
    // rejects every open racing this Redis read (even on a pool stall).
    const auto sampledAt = std::chrono::steady_clock::now();
    const auto snapshotEnd = sampledAt + std::chrono::milliseconds(service::message::vpn::kDesktopSessionLeaseMs);
    const auto snapshots = co_await querySessionDeadlines(redis(context), peerIds);

    DesktopDemand demand;
    std::vector<std::string_view> activePeerIds;
    std::vector<std::string_view> expiredPeerIds;
    for (std::size_t index = 0; index < rows.size(); ++index) {
        const auto& row = rows[index];
        const auto& snapshot = snapshots[index];
        if (snapshot.deadlineMs > snapshot.redisNowMs) {
            activePeerIds.push_back(peerIds[index]);
            continue;
        }
        const auto updatedIdle = row.template get<"updated_idle_ms">();
        const auto sinceHandshake = row.template get<"handshake_idle_ms">();
        const bool hasHandshake = row.template get<"has_handshake">();
        const auto updatedRemaining = service::message::vpn::kDesktopSessionLeaseMs - std::max<std::int64_t>(0, updatedIdle);
        const auto handshakeRemaining = hasHandshake ? service::message::vpn::kDesktopHandshakeGraceMs - std::max<std::int64_t>(0, sinceHandshake) : std::int64_t{ 0 };
        const auto remainingMs = std::max(updatedRemaining, handshakeRemaining);
        if (remainingMs <= 0) {
            expiredPeerIds.push_back(peerIds[index]);
        } else {
            demand.deadlines.reconcileAt = std::min(demand.deadlines.reconcileAt, sampledAt + std::chrono::milliseconds(remainingMs));
        }
    }
    const auto nextReservation = co_await reclaimExpired(context, expiredPeerIds, snapshotEnd);
    if (!nextReservation) {
        co_return service::common::err(nextReservation.error());
    }
    demand.deadlines.reservationAt = *nextReservation;
    if (!activePeerIds.empty()) {
        using Access = service::entities::VpnEffectiveEdgeAccessEntity;
        auto selected = db(context).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).template repository<Access>().query_builder();
        selected.select({ Access::column<"edge_peer_id">().select() }).distinct().where(Access::column<"peer_id">().in(activePeerIds)).and_where(Access::column<"edge_peer_id">().is_not_null());
        auto edges = co_await selected.template get_scalars<std::string>();
        demand.edgePeers.reserve(edges.size());
        for (auto& edge : edges) {
            demand.edgePeers.insert(std::move(edge));
        }
        // The SQL query has finished borrowing the peer IDs.
        for (std::size_t index = 0; index < snapshots.size(); ++index) {
            const auto remaining = snapshots[index].deadlineMs - snapshots[index].redisNowMs;
            if (remaining > 0) {
                demand.deadlines.addLease(std::move(peerIds[index]), sampledAt + std::chrono::milliseconds(remaining));
            }
        }
    }
    co_return demand;
}

template <typename Context>
ruvia::task<void> updatePeerHandshakes(
    Context& context,
    const std::unordered_map<std::string, std::uint64_t>& handshakes
) {
    using PeerRow = service::entities::VpnPeerEntity;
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
    auto handshakeBuilder = db(context).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).template repository<service::entities::VpnPeerEntity>().update_builder();
    handshakeBuilder
        .set(PeerRow::column<"last_handshake_at">().set(targetTimestamp))
        .set(PeerRow::column<"updated_at">().set_now())
        .where(publicKeyCol.in(publicKeys))
        .and_where(ruvia::db_expr::column(PeerRow::column<"status">().name()) == ruvia::db_expr::value("active"))
        .and_where(handshakeCol.is_null() || handshakeCol < targetTimestamp);
    handshakeBuilder.returning({ PeerRow::column<"edge_node_id">().select() });
    auto changes = co_await handshakeBuilder.get_many();
    std::vector<std::string> nodes;
    for (auto& row : changes) {
        if (!row.template is_null<"edge_node_id">()) {
            nodes.push_back(std::move(row).template take<"edge_node_id">());
        }
    }
    if (!nodes.empty()) {
        common::changed(context, message::live::topic::kEdge, message::live::joinIds(nodes));
    }
}

template <typename Context>
static ruvia::task<wireguard::RuntimeStatus> applyConfiguredHub(Context& context, const wireguard::HubConfig& config, ruvia::stop_token stop) {
    auto result = (co_await ruvia::run_blocking_joined(
                       context.worker(),
                       [hubConfig = config]() {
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
                        [hubConfig = config,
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

template <typename Context>
ruvia::task<wireguard::RuntimeStatus> applyHub(Context& context, const std::optional<wireguard::HubConfig>& config, const wireguard::HubConfig& fallback, bool enabled, ruvia::stop_token stop) {
    using Peer = service::entities::VpnPeerEntity;
    // The release UUID and its address reservation were committed together
    // with revocation. Snapshot them *before* the kernel inventory: a new
    // revoke during application belongs to the next claim, never this ACK.
    auto pending = db(context).template repository<Peer>().query_builder();
    pending.select({ Peer::column<"release_id">().select(), Peer::column<"public_key">().select() })
        .where(Peer::column<"release_id">().is_not_null());
    auto releases = co_await pending.get_many();
    wireguard::RuntimeStatus result{ .supported = false, .configured = false, .code = "hub_disabled", .message = "WireGuard hub is disabled" };
    if (enabled && config) {
        result = co_await applyConfiguredHub(context, *config, stop);
    } else if (enabled || !releases.empty()) {
        // Explicit revocation still removes keys when background Hub
        // configuration is disabled. Never acknowledge an unknown interface.
        std::optional<wireguard::HubConfig> removalConfig;
        if (!enabled) {
            removalConfig = co_await VpnHubKeyStore::loadOrInitialize(context, fallback);
        }
        if (!removalConfig) {
            co_return wireguard::RuntimeStatus{ .supported = true,
                                                .configured = false,
                                                .code = releases.empty() ? "hub_config_missing" : "peer_removal_unavailable",
                                                .message = "WireGuard Hub 配置尚未初始化" };
        }
        std::vector<std::string> keys;
        keys.reserve(releases.size());
        for (auto& release : releases) {
            if (service::common::wireguard::validKey(release.template get<"public_key">())) {
                keys.push_back(std::move(release).template take<"public_key">());
            }
        }
        if (!keys.empty()) {
            result = (co_await ruvia::run_blocking_joined(
                          context.worker(),
                          [hubConfig = *removalConfig, keys = std::move(keys), disabled = result]() {
                              for (const auto& key : keys) {
                                  const auto removed = wireguard::controller().removePeer(hubConfig, key);
                                  if (removed.supported && !removed.configured) {
                                      return removed;
                                  }
                              }
                              return disabled;
                          },
                          { .stop_token_ = stop }
                      ))
                         .take_value();
        }
    }
    if (releases.empty() || (result.supported && !result.configured)) {
        co_return result;
    }
    std::vector<std::string_view> identities;
    identities.reserve(releases.size());
    for (const auto& release : releases) {
        identities.push_back(release.template get<"release_id">());
    }
    auto confirm = db(context).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).template repository<Peer>().update_builder();
    confirm.set(Peer::column<"release_id">().set_null())
        .where(Peer::column<"release_id">().in(identities))
        .and_where(Peer::column<"status">() == "revoked");
    // The visible status changed at revocation, not at the internal release ACK.
    (void)co_await confirm.execute();
    co_return result;
}

template ruvia::task<common::Result<bool>> needsReconciliation(ruvia::context&, HubDeadlines&);
template ruvia::task<common::Result<bool>> needsReconciliation(ruvia::web_worker_context&, HubDeadlines&);

template ruvia::task<common::Result<DesktopDemand>> reclaimUnusedPeers(ruvia::context&);
template ruvia::task<common::Result<DesktopDemand>> reclaimUnusedPeers(ruvia::web_worker_context&);

template ruvia::task<void> updatePeerHandshakes(ruvia::context&, const std::unordered_map<std::string, std::uint64_t>&);
template ruvia::task<void> updatePeerHandshakes(ruvia::web_worker_context&, const std::unordered_map<std::string, std::uint64_t>&);

template ruvia::task<wireguard::RuntimeStatus> applyHub(ruvia::context&, const std::optional<wireguard::HubConfig>&, const wireguard::HubConfig&, bool, ruvia::stop_token);
template ruvia::task<wireguard::RuntimeStatus> applyHub(ruvia::web_worker_context&, const std::optional<wireguard::HubConfig>&, const wireguard::HubConfig&, bool, ruvia::stop_token);

} // namespace service::vpn::peers
