#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <db_executor.h>
#include <db_query.h>
#include <db_repository.h>
#include <edge.pb.h>
#include <exception>
#include <limits>
#include <memory>
#include <model.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <optional>
#include <redis_executor.h>
#include <span>
#include <stop_token.h>
#include <string>
#include <string_view>
#include <task.h>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>
#include <web_worker.h>

#include "service/common/http.h"
#include "service/common/message.h"
#include "service/common/uuid.h"
#include "service/common/wireguard.h"
#include "service/common/worker.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.entity.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/projection/projection.entity.h"
#include "service/features/edge/session/session.service.h"
#include "service/features/vpn/firewall/firewall.transport.h"
#include "service/features/vpn/vpn.entity.h"
#include "service/features/vpn/wireguard/wireguard.config.h"
#include "service/features/vpn/wireguard/wireguard.transport.h"
#include "service/utils/log.h"
#include "service/utils/network.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::vpn {

// Newest connection deadline of one desktop client, measured on the Redis clock.
using service::message::vpn::kDesktopSessionDeadlineScript;

// A finite score is an actual desktop expiry, failed attempt, or claim recovery
// deadline. The +inf sentinel makes startup initialization once-per-instance.
inline constexpr std::string_view kHubScheduleUpdateScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local action=ARGV[1]
if action=='initialize' then
  if redis.call('ZSCORE',KEYS[1],'initialized') then return 0 end
  redis.call('ZADD',KEYS[1],'+inf','initialized',now,'retry')
elseif action=='attempt' or action=='failed' then
  redis.call('ZADD',KEYS[1],now+300000,'retry')
else
  redis.call('ZREM',KEYS[1],'retry')
end
if action=='complete' or action=='failed' then
  if ARGV[2]~='' then redis.call('ZADD',KEYS[1],ARGV[2],'desktop')
  else redis.call('ZREM',KEYS[1],'desktop') end
end
redis.call('PEXPIRE',KEYS[1],600000)
redis.call('PUBLISH',KEYS[2],'changed')
return 1
)lua";

inline constexpr std::string_view kHubScheduleReadScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local next=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf','9007199254740991','WITHSCORES','LIMIT',0,1)
return {now,tonumber(next[2]) or 0}
)lua";

// Leave the claimed member in place at a recovery deadline until reconciliation
// acknowledges the entire operation. An exception/crash never drops the work.
inline constexpr std::string_view kHubScheduleClaimScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local due=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',now)
if not due[1] then return 0 end
for _,member in ipairs(due) do redis.call('ZADD',KEYS[1],now+300000,member) end
redis.call('PEXPIRE',KEYS[1],600000)
redis.call('PUBLISH',KEYS[2],'claimed')
return 1
)lua";

namespace feature_detail {

inline std::string rowText(const auto& row, std::size_t index) {
    return std::string(row[index].value().value_or(std::string_view{}));
}

inline std::int64_t integer(std::string_view value, std::int64_t fallback = 0) {
    return service::utils::parseInt64(
               value.empty() ? std::nullopt : std::optional<std::string_view>(value)
    )
        .value_or(fallback);
}

} // namespace feature_detail

// Edge peers demanded by live desktop sessions, and when that demand may shrink.
struct DesktopDemand final {
    std::unordered_set<std::string> edgePeers;
    // Earliest Redis-clock millisecond at which an active desktop client's
    // newest session lapses. Empty when no desktop session is active.
    std::optional<std::int64_t> nextExpiryMs;
};

class VpnRuntimeService final {
  public:
    template <typename Context>
    static ruvia::task<DesktopDemand> desktopDemand(Context& context) {
        using Op = ruvia::db_binary_operator;
        using Access = persistence::VpnEffectiveEdgeAccessEntity;
        using Peer = persistence::VpnPeerEntity;
        ruvia::db_query selections;
        auto selectionsBuilder = context.db().template repository<persistence::VpnEffectiveEdgeAccessEntity>().query_builder("access");
        selectionsBuilder.select({ { "edge_peer_id", (ruvia::db_expr::column(Access::column<"edge_peer_id">().name(), "access")).cast(ruvia::db_data_type::text) }, { "peer_id", (ruvia::db_expr::column(Access::column<"peer_id">().name(), "access")).cast(ruvia::db_data_type::text) } }).template join<persistence::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column<"id">().name(), "peer"), Op::equal, ruvia::db_expr::column(Access::column<"peer_id">().name(), "access"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::column(Peer::column<"client_managed">().name(), "peer")).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column<"peer_type">().name(), "peer"), Op::equal, ruvia::db_expr::value("windows"))).owned()));
        const auto rows = co_await selectionsBuilder.get_raw_many();
        DesktopDemand demand;
        std::unordered_set<std::string> activeClients, inactiveClients;
        for (const auto& row : rows) {
            const auto edgePeerId = feature_detail::rowText(row, 0);
            const auto clientPeerId = feature_detail::rowText(row, 1);
            if (!activeClients.contains(clientPeerId) && !inactiveClients.contains(clientPeerId)) {
                const auto key = service::message::vpn::desktopSessionKey(clientPeerId);
                const std::string_view keys[]{ key };
                const auto reply = co_await context.redis().eval(
                    kDesktopSessionDeadlineScript,
                    keys,
                    std::span<const std::string_view>{}
                );
                if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != 2 ||
                    reply.array()[0].kind() != ruvia::redis_value::kind_type::integer ||
                    reply.array()[1].kind() != ruvia::redis_value::kind_type::integer) {
                    service::utils::redis::throwValue("desktop VPN demand", reply);
                }
                const persistence::DeadlineSnapshot snapshot{ reply.array()[0].integer(), reply.array()[1].integer() };
                if (snapshot.deadlineMs > snapshot.redisNowMs) {
                    activeClients.insert(clientPeerId);
                    demand.nextExpiryMs = demand.nextExpiryMs ? std::min(*demand.nextExpiryMs, snapshot.deadlineMs) : snapshot.deadlineMs;
                } else {
                    inactiveClients.insert(clientPeerId);
                }
            }
            if (activeClients.contains(clientPeerId)) {
                demand.edgePeers.insert(edgePeerId);
            }
        }
        co_return demand;
    }

    // Reclaim client-managed Windows peers that have no live SSE session and
    // whose idle grace window has elapsed. Caller must hold kVpnAddressAllocation.
    template <typename Context>
    static ruvia::task<std::optional<std::int64_t>> reclaimUnusedPeers(Context& context) {
        using Op = ruvia::db_binary_operator;
        using Peer = persistence::VpnPeerEntity;
        ruvia::db_query staleEdge;
        const auto edgeRevokedIdleMs = (ruvia::db_expr::call(
                                            "floor",
                                            { ruvia::db_expr::binary(
                                                (ruvia::db_expr::binary(ruvia::db_expr::call("now"), Op::subtract, ruvia::db_expr::column(Peer::column<"updated_at">().name()))).extract(ruvia::db_date_part::epoch),
                                                Op::multiply,
                                                ruvia::db_expr::value(1000)
                                            ) }
                                        ))
                                           .cast(ruvia::db_data_type::big_int);
        auto staleEdgeBuilder = context.db().template repository<persistence::VpnPeerEntity>().delete_builder();
        staleEdgeBuilder
            .where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column<"peer_type">().name()), Op::equal, ruvia::db_expr::value("edge"))).owned()))
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column<"status">().name()), Op::equal, ruvia::db_expr::value("revoked"))).owned()))
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(edgeRevokedIdleMs, Op::greater_equal, ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs))).owned()));
        (void)co_await staleEdgeBuilder.execute();

        ruvia::db_query peers;
        const auto updatedIdleMs = (ruvia::db_expr::call(
                                        "floor",
                                        { ruvia::db_expr::binary(
                                            (ruvia::db_expr::binary(ruvia::db_expr::call("now"), Op::subtract, ruvia::db_expr::column(Peer::column<"updated_at">().name()))).extract(ruvia::db_date_part::epoch),
                                            Op::multiply,
                                            ruvia::db_expr::value(1000)
                                        ) }
                                    ))
                                       .cast(ruvia::db_data_type::big_int);
        const auto handshakeIdleMs = (ruvia::db_expr::call(
                                          "floor",
                                          { ruvia::db_expr::binary(
                                              (ruvia::db_expr::binary(
                                                   ruvia::db_expr::call("now"),
                                                   Op::subtract,
                                                   ruvia::db_expr::coalesce({ ruvia::db_expr::column(Peer::column<"last_handshake_at">().name()), ruvia::db_expr::column(Peer::column<"updated_at">().name()) })
                                               ))
                                                  .extract(ruvia::db_date_part::epoch),
                                              Op::multiply,
                                              ruvia::db_expr::value(1000)
                                          ) }
                                      ))
                                         .cast(ruvia::db_data_type::big_int);
        auto peersBuilder = context.db().template repository<persistence::VpnPeerEntity>().query_builder();
        peersBuilder
            .select({ { "id", (ruvia::db_expr::column(Peer::column<"id">().name())).cast(ruvia::db_data_type::text) }, { "updated_idle_ms", (updatedIdleMs).cast(ruvia::db_data_type::text) }, { "handshake_idle_ms", (handshakeIdleMs).cast(ruvia::db_data_type::text) }, { "has_handshake", (ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(Peer::column<"last_handshake_at">().name()))).cast(ruvia::db_data_type::text) } })
            .where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column<"peer_type">().name()), Op::equal, ruvia::db_expr::value("windows"))).owned()))
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column<"status">().name()), Op::not_equal, ruvia::db_expr::value("revoked"))).owned()));
        const auto rows = co_await peersBuilder.get_raw_many();
        std::optional<std::int64_t> nextExpiryMs;
        constexpr std::int64_t kHandshakeGraceMs = service::message::vpn::kDesktopSessionLeaseMs * 4;
        for (const auto& row : rows) {
            const auto peerId = feature_detail::rowText(row, 0);
            const auto updatedIdle = feature_detail::integer(feature_detail::rowText(row, 1));
            const auto handshakeIdle = feature_detail::integer(feature_detail::rowText(row, 2));
            const bool hasHandshake = feature_detail::rowText(row, 3) == "t" || feature_detail::rowText(row, 3) == "true";
            const auto key = service::message::vpn::desktopSessionKey(peerId);
            const std::string_view keys[]{ key };
            const auto reply = co_await context.redis().eval(
                kDesktopSessionDeadlineScript,
                keys,
                std::span<const std::string_view>{}
            );
            if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != 2 ||
                reply.array()[0].kind() != ruvia::redis_value::kind_type::integer ||
                reply.array()[1].kind() != ruvia::redis_value::kind_type::integer) {
                service::utils::redis::throwValue("desktop VPN peer lease", reply);
            }
            const persistence::DeadlineSnapshot snapshot{ reply.array()[0].integer(), reply.array()[1].integer() };
            if (snapshot.deadlineMs > snapshot.redisNowMs) {
                nextExpiryMs = nextExpiryMs ? std::min(*nextExpiryMs, snapshot.deadlineMs) : snapshot.deadlineMs;
                continue;
            }
            const auto updatedRemaining = service::message::vpn::kDesktopSessionLeaseMs - std::max<std::int64_t>(0, updatedIdle);
            const auto handshakeRemaining = hasHandshake ? kHandshakeGraceMs - std::max<std::int64_t>(0, handshakeIdle) : std::int64_t{ 0 };
            const auto remainingMs = std::max(updatedRemaining, handshakeRemaining);
            if (remainingMs <= 0) {
                ruvia::db_query revoke;
                auto revokeBuilder = context.db().template repository<persistence::VpnPeerEntity>().update_builder();
                revokeBuilder
                    .set({ Peer::column<"status">().name(), ruvia::db_expr::value("revoked") })
                    .set({ Peer::column<"revoked_at">().name(), ruvia::db_expr::call("now") })
                    .set({ Peer::column<"updated_at">().name(), ruvia::db_expr::call("now") })
                    .where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column<"id">().name()), Op::equal, (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid))).owned()))
                    .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column<"status">().name()), Op::not_equal, ruvia::db_expr::value("revoked"))).owned()));
                (void)co_await revokeBuilder.execute();
            } else {
                const auto expiryMs = snapshot.redisNowMs + remainingMs;
                nextExpiryMs = nextExpiryMs ? std::min(*nextExpiryMs, expiryMs) : expiryMs;
            }
        }
        co_return nextExpiryMs;
    }

    // Ownership of the host's kernel interface: kVpnReconciliation held by a
    // transaction on the Worker-local "vpn-coordination" connection, so business
    // queries keep their ordinary connection without pool self-deadlock.
    // Committing (or destroying) the returned transaction releases ownership.
    template <typename Context>
    static ruvia::task<ruvia::db_transaction> claimHub(Context& context, ruvia::stop_token stop = {}) {
        auto ownership = co_await context.db("vpn-coordination").with_options({ .stop_token_ = stop }).begin_transaction();
        co_await ownership.advisory_lock(service::message::lock::kVpnReconciliation);
        co_return ownership;
    }

    template <typename Transaction>
    static ruvia::task<void> lockAddressAllocation(Transaction& transaction) {
        co_await transaction.advisory_lock(service::message::lock::kVpnAddressAllocation);
    }

    struct Peer final {
        std::string publicKey;
        std::string assignedIpv4;
        std::string peerType;
        std::string sourceRoutes;
        std::string allowedRoutes;
        std::string edgeAddresses;
    };

    template <typename Context>
    static ruvia::task<std::vector<Peer>> loadActivePeers(Context& context) {
        using Op = ruvia::db_binary_operator;
        using Route = persistence::VpnRouteEntity;
        using RouteAccess = persistence::VpnEffectiveRouteAccessEntity;
        using EdgeAccess = persistence::VpnEffectiveEdgeAccessEntity;
        using PeerRow = persistence::VpnPeerEntity;
        using Network = persistence::VpnNetworkEntity;
        ruvia::db_query routes;
        const std::vector<ruvia::db_order_term> routeOrder{
            { ruvia::db_expr::column(Route::column<"virtual_cidr">().name(), "r") }
        };
        routes
            .select(ruvia::db_expr::aggregate("string_agg", { ruvia::db_expr::column(Route::column<"virtual_cidr">().name(), "r"), ruvia::db_expr::value(", ") }, false, routeOrder))
            .from(persistence::VpnRouteEntity::table_name(), "r")
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Route::column<"edge_peer_id">().name(), "r"), Op::equal, ruvia::db_expr::column(PeerRow::column<"id">().name(), "p"))).owned()))
            .and_where(ruvia::db_expr::column(Route::column<"enabled">().name(), "r"));
        ruvia::db_query allowed;
        const std::vector<ruvia::db_order_term> allowedOrder{
            { ruvia::db_expr::column(RouteAccess::column<"virtual_cidr">().name(), "access") }
        };
        allowed
            .select(ruvia::db_expr::aggregate("string_agg", { ruvia::db_expr::column(RouteAccess::column<"virtual_cidr">().name(), "access"), ruvia::db_expr::value(", ") }, false, allowedOrder))
            .from(persistence::VpnEffectiveRouteAccessEntity::table_name(), "access")
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(RouteAccess::column<"peer_id">().name(), "access"), Op::equal, ruvia::db_expr::column(PeerRow::column<"id">().name(), "p"))).owned()));
        ruvia::db_query addresses;
        const std::vector<ruvia::db_order_term> addressOrder{
            { ruvia::db_expr::column(EdgeAccess::column<"edge_address">().name(), "access") }
        };
        addresses
            .select(ruvia::db_expr::aggregate("string_agg", { ruvia::db_expr::column(EdgeAccess::column<"edge_address">().name(), "access"), ruvia::db_expr::value(", ") }, false, addressOrder))
            .from(persistence::VpnEffectiveEdgeAccessEntity::table_name(), "access")
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(EdgeAccess::column<"peer_id">().name(), "access"), Op::equal, ruvia::db_expr::column(PeerRow::column<"id">().name(), "p"))).owned()));
        ruvia::db_query peersQuery;
        auto peersQueryBuilder = context.db().template repository<persistence::VpnPeerEntity>().query_builder("p");
        peersQueryBuilder.select({ { "public_key", ruvia::db_expr::column(PeerRow::column<"public_key">().name(), "p") } }).add_select({ { "assigned_ipv4", ruvia::db_expr::call("host", { ruvia::db_expr::column(PeerRow::column<"assigned_ipv4">().name(), "p") }) } }).add_select({ { "peer_type", ruvia::db_expr::column(PeerRow::column<"peer_type">().name(), "p") } }).add_select({ { "value3", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(routes), ruvia::db_expr::value("") }) } }).add_select({ { "value4", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(allowed), ruvia::db_expr::value("") }) } }).add_select({ { "value5", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(addresses), ruvia::db_expr::value("") }) } }).template join<persistence::VpnNetworkEntity>(ruvia::db_join_type::inner, "n", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Network::column<"id">().name(), "n"), Op::equal, ruvia::db_expr::column(PeerRow::column<"network_id">().name(), "p"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"status">().name(), "p"), Op::equal, ruvia::db_expr::value("active"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Network::column<"status">().name(), "n"), Op::equal, ruvia::db_expr::value("enabled"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(Network::column<"deleted_at">().name(), "n"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"public_key">().name(), "p"), Op::not_equal, ruvia::db_expr::value(""))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::not_, ruvia::db_expr::column(PeerRow::column<"client_managed">().name(), "p")), Op::or_, ruvia::db_expr::call("vpn_desktop_user_authorized", { ruvia::db_expr::column(PeerRow::column<"user_id">().name(), "p") }))).owned())).add_order_by(ruvia::db_expr::column(PeerRow::column<"id">().name(), "p"));
        const auto rows = co_await peersQueryBuilder.get_raw_many();
        std::vector<Peer> peers;
        peers.reserve(rows.size());
        for (const auto& row : rows) {
            peers.push_back(Peer{
                feature_detail::rowText(row, 0),
                feature_detail::rowText(row, 1),
                feature_detail::rowText(row, 2),
                feature_detail::rowText(row, 3),
                feature_detail::rowText(row, 4),
                feature_detail::rowText(row, 5),
            });
        }
        co_return peers;
    }

    template <typename Context>
    static ruvia::task<void> updatePeerHandshake(Context& context, std::string_view publicKey, std::int64_t seconds) {
        using PeerRow = persistence::VpnPeerEntity;
        ruvia::db_query handshake;
        const auto timestamp =
            ruvia::db_expr::call("to_timestamp", { (ruvia::db_expr::value(seconds)).cast(ruvia::db_data_type::double_) });
        auto handshakeBuilder = context.db().template repository<persistence::VpnPeerEntity>().update_builder();
        handshakeBuilder.set({ PeerRow::column<"last_handshake_at">().name(), timestamp }).set({ PeerRow::column<"updated_at">().name(), ruvia::db_expr::call("now") }).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"public_key">().name()), ruvia::db_binary_operator::equal, ruvia::db_expr::value(publicKey))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"status">().name()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("active"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(PeerRow::column<"last_handshake_at">().name())), ruvia::db_binary_operator::or_, ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"last_handshake_at">().name()), ruvia::db_binary_operator::less, timestamp))).owned()));
        (void)co_await handshakeBuilder.execute();
    }
};

// Hub identity stored on the default network row. Key derivation is local
// computation; the row is the shared source for every Worker and instance.
class VpnHubKeyService final {
  public:
    static bool derivePublicKey(std::string_view privateKey, std::string& publicKey) {
        const auto privateBytes = service::common::wireguard::decodeKey(privateKey);
        if (!privateBytes) {
            return false;
        }
        using KeyPtr = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;
        KeyPtr key(EVP_PKEY_new_raw_private_key(EVP_PKEY_X25519, nullptr, privateBytes->data(), privateBytes->size()), &EVP_PKEY_free);
        if (!key) {
            return false;
        }
        service::common::wireguard::Key publicBytes{};
        std::size_t publicSize = publicBytes.size();
        if (EVP_PKEY_get_raw_public_key(key.get(), publicBytes.data(), &publicSize) != 1 || publicSize != publicBytes.size()) {
            return false;
        }
        publicKey = service::common::wireguard::encodeKey(publicBytes);
        return true;
    }

    static bool generateKeyPair(std::string& privateKey, std::string& publicKey) {
        service::common::wireguard::Key privateBytes{};
        if (RAND_bytes(privateBytes.data(), static_cast<int>(privateBytes.size())) != 1) {
            return false;
        }
        privateKey = service::common::wireguard::encodeKey(privateBytes);
        return service::common::wireguard::validManagedKey(privateKey) && derivePublicKey(privateKey, publicKey);
    }

    // The Hub private key must be a managed key: an all-zero key is public
    // knowledge and would let anyone impersonate the Hub.
    template <typename Context>
    static ruvia::task<std::optional<wireguard::HubConfig>> loadOrInitialize(Context& context, const wireguard::HubConfig& fallback) {
        using Network = persistence::VpnNetworkEntity;
        auto transaction = co_await context.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kVpnDefaultNetwork);
        ruvia::db_query network;
        auto networkBuilder = transaction.template repository<persistence::VpnNetworkEntity>().query_builder();
        networkBuilder.select({ { "hub_private_key", ruvia::db_expr::column(Network::column<"hub_private_key">().name()) }, { "hub_public_key", ruvia::db_expr::column(Network::column<"hub_public_key">().name()) }, { "hub_endpoint", ruvia::db_expr::column(Network::column<"hub_endpoint">().name()) }, { "hub_listen_port", ruvia::db_expr::column(Network::column<"hub_listen_port">().name()) } }).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Network::column<"id">().name()), ruvia::db_binary_operator::equal, (ruvia::db_expr::value(service::message::vpn::kDefaultNetworkId)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Network::column<"name">().name()), ruvia::db_binary_operator::equal, ruvia::db_expr::value(service::message::vpn::kDefaultNetworkName))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Network::column<"status">().name()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(Network::column<"deleted_at">().name()))).owned())).limit(1).set_lock({ .mode_ = ruvia::db_row_lock::update });
        const auto rows = co_await networkBuilder.get_raw_many();
        if (rows.empty()) {
            co_await transaction.commit();
            if (!service::common::wireguard::validManagedKey(fallback.privateKey)) {
                co_return std::nullopt;
            }
            co_return fallback;
        }

        auto config = fallback;
        const auto storedPrivateKey = feature_detail::rowText(rows.front(), 0);
        const auto storedPublicKey = feature_detail::rowText(rows.front(), 1);
        const auto storedEndpoint = feature_detail::rowText(rows.front(), 2);
        const auto storedPortText = feature_detail::rowText(rows.front(), 3);
        const auto storedPort = service::utils::parseInt64(std::optional<std::string_view>(storedPortText));
        config.endpoint = storedEndpoint.empty() ? fallback.endpoint : storedEndpoint;
        config.listenPort = storedPort && *storedPort > 0 && *storedPort <= 65535 ? static_cast<std::uint16_t>(*storedPort)
                                                                                  : fallback.listenPort;

        bool persist = false;
        if (storedPrivateKey.empty()) {
            if (service::common::wireguard::validManagedKey(fallback.privateKey) &&
                derivePublicKey(fallback.privateKey, config.publicKey)) {
                config.privateKey = fallback.privateKey;
            } else if (!generateKeyPair(config.privateKey, config.publicKey)) {
                co_return std::nullopt;
            }
            persist = true;
        } else {
            if (!service::common::wireguard::validManagedKey(storedPrivateKey) ||
                !derivePublicKey(storedPrivateKey, config.publicKey)) {
                co_return std::nullopt;
            }
            config.privateKey = storedPrivateKey;
            persist = storedPublicKey != config.publicKey;
        }
        if (storedEndpoint.empty() && !fallback.endpoint.empty()) {
            persist = true;
        }
        if (!storedPort || *storedPort != config.listenPort) {
            persist = true;
        }

        if (persist) {
            ruvia::db_query update;
            auto updateBuilder = transaction.template repository<persistence::VpnNetworkEntity>().update_builder();
            updateBuilder.set({ Network::column<"hub_private_key">().name(), ruvia::db_expr::value(config.privateKey) }).set({ Network::column<"hub_public_key">().name(), ruvia::db_expr::value(config.publicKey) }).set({ Network::column<"hub_endpoint">().name(), ruvia::db_expr::value(config.endpoint) }).set({ Network::column<"hub_listen_port">().name(), ruvia::db_expr::value(static_cast<int>(config.listenPort)) }).set({ Network::column<"updated_at">().name(), ruvia::db_expr::call("now") }).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Network::column<"id">().name()), ruvia::db_binary_operator::equal, (ruvia::db_expr::value(service::message::vpn::kDefaultNetworkId)).cast(ruvia::db_data_type::uuid))).owned()));
            (void)co_await updateBuilder.execute();
        }
        co_await transaction.commit();
        co_return config;
    }
};

// VPN state of Edge peers: bridge route mapping, versioned Edge configuration,
// desktop demand and the Edge-reported capability and configuration results.
class VpnEdgeService final {
  public:
    // A virtual mapping must not collide with another virtual mapping or with a
    // real target network. Real target networks themselves may repeat: each one
    // is translated behind its owning Edge peer.
    static bool virtualMappingConflicts(const service::utils::network::Ipv4Cidr& candidate, const std::optional<service::utils::network::Ipv4Cidr>& realTarget, const std::optional<service::utils::network::Ipv4Cidr>& existingVirtual) noexcept {
        return (realTarget && candidate.overlaps(*realTarget)) || (existingVirtual && candidate.overlaps(*existingVirtual));
    }

    static bool realTargetConflictsVirtual(const service::utils::network::Ipv4Cidr& candidate, const std::optional<service::utils::network::Ipv4Cidr>& existingVirtual) noexcept {
        return existingVirtual && candidate.overlaps(*existingVirtual);
    }

    // Reconcile the Edge bridge inventory with its VPN routes in one transaction
    // that holds lock::kVpnAddressAllocation, so route allocation is serialized
    // with peer address allocation and with the Hub kernel reconciliation.
    // The caller must not hold that lock or wait for this operation inside a
    // transaction that does.
    template <typename Context>
    static ruvia::task<void> syncEdgeRoutes(Context& context, std::string_view peerId, std::string_view networkId, std::string_view edgeNodeId, std::string_view actorId) {
        auto transaction = co_await context.db("vpn-address-allocation").begin_transaction();
        co_await VpnRuntimeService::lockAddressAllocation(transaction);
        co_await syncEdgeBridgeRoutes(transaction, peerId, networkId, edgeNodeId, actorId, context.template worker_state<service::common::UuidV7State>());
        co_await transaction.commit();
    }

    struct ActivatedPeer final {
        std::string peerId;
        std::string networkId;
        std::string networkOwner;
    };

    // Install the key an approved EdgeNode reported on its non-revoked edge peers.
    template <typename Context>
    static ruvia::task<std::vector<ActivatedPeer>> activateEdgePeers(Context& context, std::string_view nodeId, std::string_view publicKey) {
        using Op = ruvia::db_binary_operator;
        using PeerRow = persistence::VpnPeerEntity;
        using Network = persistence::VpnNetworkEntity;
        ruvia::db_query activated;
        auto activatedBuilder = context.db().template repository<persistence::VpnPeerEntity>().update_builder("p");
        activatedBuilder.set({ PeerRow::column<"public_key">().name(), ruvia::db_expr::value(publicKey) }).set({ PeerRow::column<"status">().name(), ruvia::db_expr::value(std::string_view{ "active" }) }).set({ PeerRow::column<"updated_at">().name(), ruvia::db_expr::call("now") }).template update_from<persistence::VpnNetworkEntity>("n").where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"peer_type">().name(), "p"), Op::equal, ruvia::db_expr::value(std::string_view{ "edge" }))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"edge_node_id">().name(), "p"), Op::equal, (ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"status">().name(), "p"), Op::not_equal, ruvia::db_expr::value(std::string_view{ "revoked" }))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Network::column<"id">().name(), "n"), Op::equal, ruvia::db_expr::column(PeerRow::column<"network_id">().name(), "p"))).owned())).returning({ { "id", (ruvia::db_expr::column(PeerRow::column<"id">().name(), "p")).cast(ruvia::db_data_type::text) }, { "network_id", (ruvia::db_expr::column(PeerRow::column<"network_id">().name(), "p")).cast(ruvia::db_data_type::text) }, { "created_by", (ruvia::db_expr::column(Network::column<"created_by">().name(), "n")).cast(ruvia::db_data_type::text) } });
        const auto rows = co_await activatedBuilder.get_raw_many();
        std::vector<ActivatedPeer> peers;
        peers.reserve(rows.size());
        for (const auto& row : rows) {
            peers.push_back(ActivatedPeer{ feature_detail::rowText(row, 0), feature_detail::rowText(row, 1), feature_detail::rowText(row, 2) });
        }
        co_return peers;
    }

    // Project a terminal Edge VPN configuration result onto the peer's routes.
    // Only the newest revision of an enabled configuration changes route state:
    // an on-demand stop changes tunnel runtime only, and preallocated mappings
    // remain available to desktop discovery and the next enabled client.
    template <typename Context>
    static ruvia::task<void> applyConfigResult(Context& context, const service::message::vpn::EdgeConfigResult& result) {
        if (!result.get<"enabled">().value_) {
            co_return;
        }
        using Op = ruvia::db_binary_operator;
        using Route = persistence::VpnRouteEntity;
        using PeerRow = persistence::VpnPeerEntity;
        const auto peerId = result.get<"peerId">().view();
        ruvia::db_query revision;
        revision.select(ruvia::db_expr::column(PeerRow::column<"config_revision">().name()))
            .from(persistence::VpnPeerEntity::table_name())
            .where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"id">().name()), Op::equal, (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid))).owned()));
        ruvia::db_query update;
        const auto applied = result.get<"applied">().value_;
        const auto status =
            applied ? ruvia::db_expr::case_when(
                          { { ruvia::db_expr::column(Route::column<"enabled">().name(), "route"),
                              (ruvia::db_expr::value(std::string_view{ "active" })).cast(ruvia::db_data_type::text) } },
                          (ruvia::db_expr::value(std::string_view{ "disabled" })).cast(ruvia::db_data_type::text)
                      )
                    : (ruvia::db_expr::value(std::string_view{ "error" })).cast(ruvia::db_data_type::text);
        const auto lastError = applied ? std::string_view{} : result.get<"errorMessage">().view();
        auto updateBuilder = context.db().template repository<persistence::VpnRouteEntity>().update_builder("route");
        updateBuilder.set({ Route::column<"status">().name(), status }).set({ Route::column<"last_error">().name(), (ruvia::db_expr::value(lastError)).cast(ruvia::db_data_type::text) }).set({ Route::column<"updated_at">().name(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Route::column<"edge_peer_id">().name(), "route"), Op::equal, (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::subquery(revision), Op::equal, (ruvia::db_expr::value(result.get<"configVersion">().value_)).cast(ruvia::db_data_type::big_int))).owned()));
        (void)co_await updateBuilder.execute();
    }

    // Queue a complete, versioned VPN configuration for an Edge peer. The actor
    // is optional for background projection: in that case the VPN network owner
    // is used so edge_task.created_by remains a valid audit subject.
    template <typename Context>
    static ruvia::task<void> queueEdgeConfig(Context& c, std::string_view peerId, std::string_view actorId = {}) {
        using Op = ruvia::db_binary_operator;
        using PeerRow = persistence::VpnPeerEntity;
        using Network = persistence::VpnNetworkEntity;
        using Route = persistence::VpnRouteEntity;
        using Node = service::edge::persistence::EdgeNodeEntity;
        using Task = service::edge::persistence::EdgeTaskEntity;
        // Capability reports and desktop demand changes may arrive on different
        // Workers. Serialize revisions without sharing their connections or state.
        auto configuration = co_await c.db("vpn-edge-config").begin_transaction();
        co_await configuration.advisory_lock(peerId, service::message::lock::kVpnEdgeConfigSeed);
        ruvia::db_query peer;
        const auto capability = ruvia::db_expr::call(
            "lower",
            { ruvia::db_expr::coalesce({ ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(Node::column<"capability">().name(), "e"), Op::json_get, ruvia::db_expr::value("vpn")), Op::json_get_text, ruvia::db_expr::value("supportsVpn")), ruvia::db_expr::value("") }) }
        );
        auto peerBuilder = configuration.template repository<persistence::VpnPeerEntity>().query_builder("p");
        peerBuilder.select({ { "id", ruvia::db_expr::column(PeerRow::column<"id">().name(), "p") }, { "network_id", ruvia::db_expr::column(PeerRow::column<"network_id">().name(), "p") }, { "edge_node_id", ruvia::db_expr::column(PeerRow::column<"edge_node_id">().name(), "p") }, { "assigned_ipv4", ruvia::db_expr::call("host", { ruvia::db_expr::column(PeerRow::column<"assigned_ipv4">().name(), "p") }) }, { "config_revision", ruvia::db_expr::column(PeerRow::column<"config_revision">().name(), "p") }, { "status", ruvia::db_expr::column(PeerRow::column<"status">().name(), "p") }, { "hub_public_key", ruvia::db_expr::column(Network::column<"hub_public_key">().name(), "n") }, { "hub_endpoint", ruvia::db_expr::column(Network::column<"hub_endpoint">().name(), "n") }, { "hub_listen_port", ruvia::db_expr::column(Network::column<"hub_listen_port">().name(), "n") }, { "created_by", (ruvia::db_expr::column(Network::column<"created_by">().name(), "n")).cast(ruvia::db_data_type::text) }, { "value10", ruvia::db_expr::column(Network::column<"status">().name(), "n") } }).template join<Network>(ruvia::db_join_type::inner, "n", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Network::column<"id">().name(), "n"), Op::equal, ruvia::db_expr::column(PeerRow::column<"network_id">().name(), "p"))).owned())).template join<Node>(ruvia::db_join_type::inner, "e", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Node::column<"id">().name(), "e"), Op::equal, ruvia::db_expr::column(PeerRow::column<"edge_node_id">().name(), "p"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"id">().name(), "p"), Op::equal, (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"peer_type">().name(), "p"), Op::equal, ruvia::db_expr::value("edge"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Node::column<"enrollment_status">().name(), "e"), Op::equal, ruvia::db_expr::value("approved"))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(capability, Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("true"), ruvia::db_expr::value("t"), ruvia::db_expr::value("1") }))).owned())).limit(1);
        const auto rows = co_await peerBuilder.get_raw_many();
        if (rows.empty()) {
            co_return;
        }

        const auto nodeId = feature_detail::rowText(rows.front(), 2);
        ruvia::db_query routes;
        auto routesBuilder = configuration.template repository<persistence::VpnRouteEntity>().query_builder();
        routesBuilder.select({ { "id", (ruvia::db_expr::column(Route::column<"id">().name())).cast(ruvia::db_data_type::text) }, { "virtual_cidr", ruvia::db_expr::column(Route::column<"virtual_cidr">().name()) }, { "target_cidr", ruvia::db_expr::column(Route::column<"target_cidr">().name()) }, { "mode", ruvia::db_expr::column(Route::column<"mode">().name()) }, { "nat_mode", ruvia::db_expr::column(Route::column<"nat_mode">().name()) }, { "enabled", ruvia::db_expr::column(Route::column<"enabled">().name()) } }).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Route::column<"edge_peer_id">().name()), Op::equal, (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid))).owned())).add_order_by(ruvia::db_expr::column(Route::column<"virtual_cidr">().name())).limit(16);
        const auto routeRows = co_await routesBuilder.get_raw_many();
        auto& uuidState = c.template worker_state<service::common::UuidV7State>();
        const auto requestId = service::utils::nextUuid(uuidState);
        std::uint8_t requestBytes[16]{};
        if (!service::common::uuidBytes(requestId, requestBytes)) {
            co_return;
        }
        auto envelope = service::edge::protocol::outbound(service::utils::nextUuid(uuidState), service::message::utcNowMilliseconds(), c.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
        auto* request = envelope.mutable_vpn_config_request();
        request->set_request_id(service::edge::protocol::bytes(requestBytes, sizeof(requestBytes)));
        const auto nextVersion = feature_detail::integer(feature_detail::rowText(rows.front(), 4)) + 1;
        request->set_config_version(static_cast<std::uint64_t>(nextVersion));
        const auto revoked = feature_detail::rowText(rows.front(), 5) == "revoked";
        const auto networkDisabled = feature_detail::rowText(rows.front(), 10) != "enabled";
        const auto demand = co_await VpnRuntimeService::desktopDemand(c);
        request->set_enabled(!revoked && !networkDisabled && demand.edgePeers.contains(std::string(peerId)));
        request->set_hub_public_key(feature_detail::rowText(rows.front(), 6));
        request->set_hub_endpoint(feature_detail::rowText(rows.front(), 7));
        request->set_hub_listen_port(static_cast<std::uint32_t>(feature_detail::integer(feature_detail::rowText(rows.front(), 8), 51820)));
        request->set_edge_address(feature_detail::rowText(rows.front(), 3) + "/32");
        if (request->enabled()) {
            for (const auto& row : routeRows) {
                auto* route = request->add_routes();
                route->set_route_id(feature_detail::rowText(row, 0));
                route->set_virtual_cidr(feature_detail::rowText(row, 1));
                route->set_target_cidr(feature_detail::rowText(row, 2));
                route->set_mode(feature_detail::rowText(row, 3));
                route->set_nat_mode(feature_detail::rowText(row, 4));
                route->set_enabled(feature_detail::rowText(row, 5) == "t");
            }
        }
        const auto wire = service::edge::protocol::encode(envelope);
        if (wire.empty()) {
            co_return;
        }
        const auto createdBy = actorId.empty() ? feature_detail::rowText(rows.front(), 9) : std::string(actorId);
        if (createdBy.empty()) {
            co_return;
        }
        ruvia::db_query superseded;
        superseded.update(Task::table_name())
            .set({ Task::column<"status">().name(), ruvia::db_expr::value("failed") })
            .set({ Task::column<"result">().name(), ruvia::db_expr::call("jsonb_build_object", { (ruvia::db_expr::value("configVersion")).cast(ruvia::db_data_type::text), ruvia::db_expr::binary(ruvia::db_expr::column(Task::column<"request">().name()), Op::json_get_text, (ruvia::db_expr::value("configVersion")).cast(ruvia::db_data_type::text)), (ruvia::db_expr::value("errorCode")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value("superseded")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value("errorMessage")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value("superseded by newer VPN configuration")).cast(ruvia::db_data_type::text) }) })
            .set({ Task::column<"updated_at">().name(), ruvia::db_expr::call("now") })
            .set({ Task::column<"completed_at">().name(), ruvia::db_expr::call("now") })
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Task::column<"node_id">().name()), Op::equal, (ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid))).owned()))
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Task::column<"task_type">().name()), Op::equal, ruvia::db_expr::value("vpn"))).owned()))
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Task::column<"status">().name()), Op::not_in, ruvia::db_expr::list({ ruvia::db_expr::value("succeeded"), ruvia::db_expr::value("failed") }))).owned()))
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(Task::column<"request">().name()), Op::json_get_text, ruvia::db_expr::value("peerId")), Op::equal, (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::text))).owned()));
        ruvia::db_query task;
        const std::array<std::string_view, 5> taskColumns{ Task::column<"id">().name(), Task::column<"node_id">().name(), Task::column<"task_type">().name(), Task::column<"request">().name(), Task::column<"created_by">().name() };
        auto taskBuilder = configuration.template repository<Task>().insert_builder();
        ruvia::db_values_builder taskValues(taskColumns);
        taskBuilder.with("superseded", superseded);
        taskValues.row({ (ruvia::db_expr::value(requestId)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value("vpn"), ruvia::db_expr::call("jsonb_build_object", { (ruvia::db_expr::value("peerId")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::text), (ruvia::db_expr::value("configVersion")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(nextVersion)).cast(ruvia::db_data_type::big_int), (ruvia::db_expr::value("enabled")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(request->enabled())).cast(ruvia::db_data_type::boolean) }), (ruvia::db_expr::value(createdBy)).cast(ruvia::db_data_type::uuid) });
        taskBuilder.insert_from(taskColumns, taskValues.query());
        (void)co_await taskBuilder.execute();
        ruvia::db_query revision;
        auto revisionBuilder = configuration.template repository<persistence::VpnPeerEntity>().update_builder();
        revisionBuilder.set({ PeerRow::column<"config_revision">().name(), ruvia::db_expr::value(nextVersion) }).set({ PeerRow::column<"updated_at">().name(), ruvia::db_expr::call("now") }).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"id">().name()), Op::equal, (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid))).owned()));
        (void)co_await revisionBuilder.execute();
        co_await configuration.commit();
        co_await service::edge::dispatch::enqueue(c.redis(), c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId, wire);
    }

    // Queue a configuration for every edge peer whose last requested enabled
    // state differs from the current desktop demand. An unchanged demand sends
    // nothing, so repeated calls are idempotent.
    template <typename Context>
    static ruvia::task<DesktopDemand> synchronizeEdgeDemand(Context& context) {
        using Op = ruvia::db_binary_operator;
        using PeerRow = persistence::VpnPeerEntity;
        using Task = service::edge::persistence::EdgeTaskEntity;
        auto demand = co_await VpnRuntimeService::desktopDemand(context);
        ruvia::db_query latest;
        latest
            .select(ruvia::db_expr::binary(ruvia::db_expr::column(Task::column<"request">().name(), "task"), Op::json_get_text, ruvia::db_expr::value("enabled")))
            .from(Task::table_name(), "task")
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Task::column<"task_type">().name(), "task"), Op::equal, ruvia::db_expr::value("vpn"))).owned()))
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(Task::column<"request">().name(), "task"), Op::json_get_text, ruvia::db_expr::value("peerId")), Op::equal, (ruvia::db_expr::column(PeerRow::column<"id">().name(), "peer")).cast(ruvia::db_data_type::text))).owned()))
            .add_order_by(ruvia::db_expr::column(Task::column<"created_at">().name(), "task"), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::column(Task::column<"id">().name(), "task"), ruvia::order_direction::desc)
            .limit(1);
        ruvia::db_query peers;
        auto peersBuilder = context.db().template repository<persistence::VpnPeerEntity>().query_builder("peer");
        peersBuilder.select({ { "id", (ruvia::db_expr::column(PeerRow::column<"id">().name(), "peer")).cast(ruvia::db_data_type::text) } }).add_select({ { "value1", ruvia::db_expr::subquery(latest) } }).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(PeerRow::column<"peer_type">().name(), "peer"), Op::equal, ruvia::db_expr::value("edge"))).owned()));
        const auto rows = co_await peersBuilder.get_raw_many();
        for (const auto& row : rows) {
            const auto peerId = feature_detail::rowText(row, 0);
            const auto previous = feature_detail::rowText(row, 1);
            const auto desired = demand.edgePeers.contains(peerId) ? "true" : "false";
            if (previous != desired) {
                co_await queueEdgeConfig(context, peerId);
            }
        }
        co_return demand;
    }

  private:
    // Reconcile the Edge bridge inventory with its VPN routes. The operation
    // keeps a user-selected virtual network while the bridge prefix remains
    // compatible. A prefix change necessarily selects a new equally-sized
    // virtual network. Real LAN prefixes are local to each Edge peer and may
    // repeat across sites; virtual prefixes remain globally unique so the Hub
    // can route them unambiguously.
    template <typename Db>
    static ruvia::task<void> syncEdgeBridgeRoutes(Db& db, std::string_view peerId, std::string_view networkId, std::string_view edgeNodeId, std::string_view actorId, service::common::UuidV7State& uuidState) {
        struct RouteRecord final {
            std::string id;
            std::string lanInterface;
            std::optional<service::utils::network::Ipv4Cidr> target;
            std::optional<service::utils::network::Ipv4Cidr> virtualNetwork;
        };

        struct BridgeRecord final {
            std::string lanInterface;
            service::utils::network::Ipv4Cidr target;
        };

        using Op = ruvia::db_binary_operator;
        using Bridge = service::edge::persistence::EdgeNodeNetworkEntity;
        using Route = persistence::VpnRouteEntity;
        ruvia::db_query bridgeQuery;
        auto bridgeQueryBuilder = db.template repository<Bridge>().query_builder();
        bridgeQueryBuilder.select({ { "name", ruvia::db_expr::column(Bridge::column<"name">().name()) }, { "device", ruvia::db_expr::column(Bridge::column<"device">().name()) }, { "ipv4", ruvia::db_expr::column(Bridge::column<"ipv4">().name()) }, { "prefix_length", ruvia::db_expr::column(Bridge::column<"prefix_length">().name()) } }).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Bridge::column<"node_id">().name()), Op::equal, (ruvia::db_expr::value(edgeNodeId)).cast(ruvia::db_data_type::uuid))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Bridge::column<"is_bridge">().name()), Op::equal, ruvia::db_expr::value(true))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::coalesce({ ruvia::db_expr::column(Bridge::column<"ipv4">().name()), ruvia::db_expr::value("") }), Op::not_equal, ruvia::db_expr::value(""))).owned())).and_where(ruvia::db_expr::column(Bridge::column<"prefix_length">().name()).between(ruvia::db_expr::value(1), ruvia::db_expr::value(30))).add_order_by(ruvia::db_expr::column(Bridge::column<"name">().name()));
        const auto bridgeRows = co_await bridgeQueryBuilder.get_raw_many();
        std::vector<BridgeRecord> bridges;
        for (const auto& row : bridgeRows) {
            const auto address = feature_detail::rowText(row, 2);
            const auto prefix = feature_detail::integer(feature_detail::rowText(row, 3));
            const auto target = service::utils::network::networkCidr(address, static_cast<std::uint8_t>(prefix));
            if (!target || !service::utils::network::isPrivateIpv4(*target)) {
                continue;
            }
            const auto name = feature_detail::rowText(row, 1).empty() ? feature_detail::rowText(row, 0) : feature_detail::rowText(row, 1);
            if (!name.empty()) {
                bridges.push_back(BridgeRecord{ name, *target });
            }
        }
        if (bridges.empty()) {
            service::common::fail(21008, "EdgeNode 尚未上报可映射的私有桥接 LAN 网段", 409);
        }

        const auto routeColumns = [](ruvia::db_query& query) {
            return std::vector<ruvia::db_selection>{
                { "id", (ruvia::db_expr::column(Route::column<"id">().name())).cast(ruvia::db_data_type::text) },
                { "lan_interface", ruvia::db_expr::column(Route::column<"lan_interface">().name()) },
                { "target_cidr", ruvia::db_expr::column(Route::column<"target_cidr">().name()) },
                { "virtual_cidr", ruvia::db_expr::column(Route::column<"virtual_cidr">().name()) },
            };
        };
        const auto routeRecord = [](const auto& row) {
            return RouteRecord{ feature_detail::rowText(row, 0), feature_detail::rowText(row, 1), service::utils::network::parseCidr(feature_detail::rowText(row, 2), 1, 30), service::utils::network::parseCidr(feature_detail::rowText(row, 3), 1, 30) };
        };
        ruvia::db_query currentQuery;
        const auto currentColumns = routeColumns(currentQuery);
        auto currentQueryBuilder = db.template repository<persistence::VpnRouteEntity>().query_builder();
        currentQueryBuilder.select(currentColumns).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Route::column<"edge_peer_id">().name()), Op::equal, (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid))).owned())).add_order_by(ruvia::db_expr::column(Route::column<"id">().name()));
        const auto currentRows = co_await currentQueryBuilder.get_raw_many();
        std::vector<RouteRecord> current;
        current.reserve(currentRows.size());
        for (const auto& row : currentRows) {
            current.push_back(routeRecord(row));
        }

        ruvia::db_query allRoutesQuery;
        const auto allColumns = routeColumns(allRoutesQuery);
        auto allRoutesQueryBuilder = db.template repository<persistence::VpnRouteEntity>().query_builder();
        allRoutesQueryBuilder.select(allColumns);
        const auto allRows = co_await allRoutesQueryBuilder.get_raw_many();
        std::vector<RouteRecord> allRoutes;
        allRoutes.reserve(allRows.size());
        for (const auto& row : allRows) {
            allRoutes.push_back(routeRecord(row));
        }

        const auto conflicts = [&](const service::utils::network::Ipv4Cidr& candidate, std::string_view excludedId) {
            for (const auto& route : allRoutes) {
                if (route.id == excludedId) {
                    continue;
                }
                if (virtualMappingConflicts(candidate, route.target, route.virtualNetwork)) {
                    return true;
                }
            }
            return false;
        };
        const auto chooseVirtual = [&](const service::utils::network::Ipv4Cidr& target, std::string_view excludedId) -> std::optional<service::utils::network::Ipv4Cidr> {
            if (const auto preferred = service::message::vpn::mappedVirtualCidr(target);
                preferred && !preferred->overlaps(target) && !conflicts(*preferred, excludedId)) {
                return preferred;
            }
            if (target.prefix < service::message::vpn::kVirtualLanPool.prefix) {
                return std::nullopt;
            }
            const auto blockSize = static_cast<std::uint64_t>(target.size());
            for (std::uint64_t offset = 0; offset < service::message::vpn::kVirtualLanPool.size(); offset += blockSize) {
                const service::utils::network::Ipv4Cidr candidate{ static_cast<std::uint32_t>(service::message::vpn::kVirtualLanPool.network + offset), target.prefix };
                if (!candidate.overlaps(target) && !conflicts(candidate, excludedId)) {
                    return candidate;
                }
            }
            return std::nullopt;
        };

        std::unordered_set<std::string> claimed;
        for (const auto& bridge : bridges) {
            auto existing = std::find_if(current.begin(), current.end(), [&](const auto& route) {
                return !claimed.contains(route.id) &&
                    ((route.target && route.target->network == bridge.target.network && route.target->prefix == bridge.target.prefix) ||
                     route.lanInterface == bridge.lanInterface);
            });
            std::string routeId;
            std::optional<service::utils::network::Ipv4Cidr> virtualNetwork;
            if (existing != current.end()) {
                routeId = existing->id;
                claimed.emplace(routeId);
                if (existing->virtualNetwork && existing->virtualNetwork->prefix == bridge.target.prefix &&
                    service::message::vpn::kVirtualLanPool.contains(existing->virtualNetwork->network) &&
                    service::message::vpn::kVirtualLanPool.contains(existing->virtualNetwork->network + existing->virtualNetwork->size() - 1U) &&
                    !existing->virtualNetwork->overlaps(bridge.target) && !conflicts(*existing->virtualNetwork, routeId)) {
                    virtualNetwork = existing->virtualNetwork;
                } else {
                    virtualNetwork = chooseVirtual(bridge.target, routeId);
                }
            } else {
                virtualNetwork = chooseVirtual(bridge.target, {});
            }
            const auto excludedId = existing != current.end() ? existing->id : std::string{};
            for (const auto& route : allRoutes) {
                if (route.id == excludedId) {
                    continue;
                }
                if (realTargetConflictsVirtual(bridge.target, route.virtualNetwork)) {
                    service::common::fail(21002, "真实 LAN 与已有虚拟网段重叠", 409);
                }
            }
            if (!virtualNetwork) {
                service::common::fail(21009, "没有可用的全局唯一虚拟网段", 409);
            }
            const auto targetCidr = bridge.target.text();
            const auto virtualCidr = virtualNetwork->text();
            if (existing != current.end()) {
                ruvia::db_query route;
                auto routeBuilder = db.template repository<persistence::VpnRouteEntity>().update_builder();
                routeBuilder.set({ Route::column<"network_id">().name(), (ruvia::db_expr::value(networkId)).cast(ruvia::db_data_type::uuid) }).set({ Route::column<"lan_interface">().name(), ruvia::db_expr::value(bridge.lanInterface) }).set({ Route::column<"target_cidr">().name(), ruvia::db_expr::value(targetCidr) }).set({ Route::column<"virtual_cidr">().name(), ruvia::db_expr::value(virtualCidr) }).set({ Route::column<"mode">().name(), ruvia::db_expr::value("nat") }).set({ Route::column<"nat_mode">().name(), ruvia::db_expr::value("masquerade") }).set({ Route::column<"enabled">().name(), ruvia::db_expr::value(true) }).set({ Route::column<"status">().name(), ruvia::db_expr::value("active") }).set({ Route::column<"last_error">().name(), ruvia::db_expr::value("") }).set({ Route::column<"updated_at">().name(), ruvia::db_expr::call("now") }).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(Route::column<"id">().name()), Op::equal, (ruvia::db_expr::value(routeId)).cast(ruvia::db_data_type::uuid))).owned()));
                (void)co_await routeBuilder.execute();
                for (auto& route : allRoutes) {
                    if (route.id == routeId) {
                        route.lanInterface = bridge.lanInterface;
                        route.target = bridge.target;
                        route.virtualNetwork = virtualNetwork;
                    }
                }
            } else {
                const auto id = service::utils::nextUuid(uuidState);
                ruvia::db_query route;
                const std::array<std::string_view, 11> routeColumns{ Route::column<"id">().name(), Route::column<"network_id">().name(), Route::column<"edge_peer_id">().name(), Route::column<"lan_interface">().name(), Route::column<"target_cidr">().name(), Route::column<"virtual_cidr">().name(), Route::column<"mode">().name(), Route::column<"nat_mode">().name(), Route::column<"enabled">().name(), Route::column<"status">().name(), Route::column<"created_by">().name() };
                auto routeBuilder = db.template repository<Route>().insert_builder();
                ruvia::db_values_builder routeValues(routeColumns);
                routeValues.row({ (ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(networkId)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(bridge.lanInterface), ruvia::db_expr::value(targetCidr), ruvia::db_expr::value(virtualCidr), ruvia::db_expr::value("nat"), ruvia::db_expr::value("masquerade"), ruvia::db_expr::value(true), ruvia::db_expr::value("active"), (ruvia::db_expr::value(actorId)).cast(ruvia::db_data_type::uuid) });
                routeBuilder.insert_from(routeColumns, routeValues.query());
                (void)co_await routeBuilder.execute();
                allRoutes.push_back(RouteRecord{ id, bridge.lanInterface, bridge.target, virtualNetwork });
            }
        }
    }
};

// Hub business operations are independent of the worker task driving deadlines.
class VpnHubService final {
  public:
    VpnHubService(wireguard::HubConfig fallback, std::string instanceId, bool hubEnabled = true)
        : fallback_(std::move(fallback)), instanceId_(std::move(instanceId)), hubEnabled_(hubEnabled) {}

    [[nodiscard]] std::string scheduleChannel() const {
        return service::message::vpn::hubScheduleChannel(instanceId_);
    }

    ruvia::task<void> initialize(ruvia::web_worker_context& context) {
        co_await updateSchedule(context, "initialize");
    }

    ruvia::task<std::optional<std::chrono::milliseconds>> nextDeadline(ruvia::web_worker_context& context) {
        const auto key = service::message::vpn::hubScheduleKey(instanceId_);
        const std::string_view keys[]{ key };
        const auto reply = co_await context.redis().eval(kHubScheduleReadScript, keys, std::span<const std::string_view>{});
        if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != 2 ||
            reply.array()[0].kind() != ruvia::redis_value::kind_type::integer ||
            reply.array()[1].kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("VPN deadline", reply);
        }
        const persistence::DeadlineSnapshot snapshot{ reply.array()[0].integer(), reply.array()[1].integer() };
        if (snapshot.deadlineMs == 0) {
            co_return std::nullopt;
        }
        co_return std::chrono::milliseconds(std::max(std::int64_t{ 0 }, snapshot.deadlineMs - snapshot.redisNowMs));
    }

    ruvia::task<void> executeDue(ruvia::web_worker_context& context, ruvia::stop_token stop) {
        if (stop.stop_requested()) {
            co_return;
        }
        const auto key = service::message::vpn::hubScheduleKey(instanceId_);
        const auto channel = scheduleChannel();
        const std::string_view keys[]{ key, channel };
        const auto reply = co_await context.redis().with_options({ .stop_token_ = stop }).eval(kHubScheduleClaimScript, keys, std::span<const std::string_view>{});
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("VPN deadline claim", reply);
        }
        if (reply.integer() == 1) {
            const auto status = co_await reconcile(context, stop);
            if (status.supported && !status.configured && status.code != "hub_config_missing") {
                LOG_WARN << "VPN reconciliation is incomplete: " << status.code << ' ' << status.message;
            }
        }
    }

    ruvia::task<std::string> executeOperation(ruvia::web_worker_context& context, std::string_view operation, std::string_view payload, ruvia::stop_token stop) {
        namespace contract = service::message::vpn;
        if (stop.stop_requested()) {
            service::common::fail(10004, "VPN background operation cancelled", 503);
        }

        if (operation == contract::kQueueEdgeConfigOperation) {
            const auto request = service::message::rpc::decodeLinePair(payload);
            if (!request || !service::common::isUuid(request->first) || !service::common::isUuid(request->second)) {
                service::common::fail(10002, "VPN Edge 配置请求无效", 400);
            }
            co_await VpnEdgeService::queueEdgeConfig(context, request->first, request->second);
            co_return "{}";
        }

        if (operation == contract::kSyncEdgeRoutesOperation) {
            const auto parsedRequest = ruvia::parse_json<contract::EdgeRouteSync>(payload);
            if (!parsedRequest.has_value()) {
                throw std::invalid_argument("invalid edge route synchronization request");
            }
            const auto& request = parsedRequest.value();
            if (!service::common::isUuid(request.get<"peerId">().view()) ||
                !service::common::isUuid(request.get<"networkId">().view()) ||
                !service::common::isUuid(request.get<"edgeNodeId">().view()) ||
                !service::common::isUuid(request.get<"actorId">().view())) {
                service::common::fail(10002, "VPN 路由同步请求无效", 400);
            }
            co_await VpnEdgeService::syncEdgeRoutes(context, request.get<"peerId">().view(), request.get<"networkId">().view(), request.get<"edgeNodeId">().view(), request.get<"actorId">().view());
            co_return "{}";
        }

        if (operation == contract::kReconcileOperation) {
            const auto result = co_await reconcile(context, stop);
            if (result.supported && !result.configured && result.code != "hub_config_missing") {
                service::common::fail(21005, "VPN Hub reconciliation failed: " + result.message, 503);
            }
            co_return runtimeStatusJson(result);
        }

        if (operation == contract::kRemovePeerOperation) {
            co_await removePeer(context, payload);
            co_return "{}";
        }

        if (operation == contract::kEdgeCapabilityOperation) {
            const auto parsedRequest = ruvia::parse_json<contract::EdgeCapability>(payload);
            if (!parsedRequest.has_value()) {
                throw std::invalid_argument("invalid edge capability request");
            }
            const auto& request = parsedRequest.value();
            if (!service::common::isUuid(request.get<"nodeId">().view()) ||
                !service::common::wireguard::validManagedKey(request.get<"publicKey">().view())) {
                service::common::fail(10002, "VPN Edge 能力通知无效", 400);
            }
            const std::string nodeId(request.get<"nodeId">().view());
            try {
                co_await activateEdge(context, nodeId, request.get<"publicKey">().view());
            } catch (const std::exception& error) {
                LOG_ERROR << "VPN edge capability for node " << nodeId << " failed: " << error.what();
                throw;
            }
            co_return "{}";
        }

        if (operation == contract::kEdgeConfigResultOperation) {
            const auto parsedRequest = ruvia::parse_json<contract::EdgeConfigResult>(payload);
            if (!parsedRequest.has_value()) {
                throw std::invalid_argument("invalid edge configuration result");
            }
            const auto& request = parsedRequest.value();
            if (!service::common::isUuid(request.get<"peerId">().view())) {
                service::common::fail(10002, "VPN Edge 配置结果无效", 400);
            }
            try {
                co_await VpnEdgeService::applyConfigResult(context, request);
            } catch (const std::exception& error) {
                LOG_ERROR << "VPN edge config result for peer " << request.get<"peerId">().view()
                          << " failed: " << error.what();
                throw;
            }
            co_return "{}";
        }

        service::common::fail(10002, "Unknown VPN background operation", 400);
    }

  private:
    ruvia::task<void> updateSchedule(ruvia::web_worker_context& context, std::string_view action, std::optional<std::int64_t> desktop = std::nullopt) {
        const auto key = service::message::vpn::hubScheduleKey(instanceId_);
        const auto channel = scheduleChannel();
        const auto deadline = desktop ? std::to_string(*desktop) : std::string{};
        const std::string_view keys[]{ key, channel };
        const std::string_view arguments[]{ action, deadline };
        const auto reply = co_await context.redis().eval(kHubScheduleUpdateScript, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("VPN deadline update", reply);
        }
    }

    // Activation is committed first, so the Hub must learn the reported key even
    // when a later route synchronization fails; that failure is rethrown after.
    ruvia::task<void> activateEdge(ruvia::web_worker_context& context, std::string_view nodeId, std::string_view publicKey) {
        const auto peers = co_await VpnEdgeService::activateEdgePeers(context, nodeId, publicKey);
        std::exception_ptr failure;
        try {
            for (const auto& peer : peers) {
                co_await VpnEdgeService::syncEdgeRoutes(context, peer.peerId, peer.networkId, nodeId, peer.networkOwner);
                co_await VpnEdgeService::queueEdgeConfig(context, peer.peerId);
            }
        } catch (...) {
            failure = std::current_exception();
        }
        if (!peers.empty()) {
            const auto status = co_await reconcile(context);
            if (status.supported && !status.configured && status.code != "hub_config_missing") {
                LOG_WARN << "VPN Hub reconciliation after edge capability of node " << nodeId
                         << " is incomplete: " << status.code << ' ' << status.message;
            }
        }
        if (failure) {
            std::rethrow_exception(failure);
        }
    }

    // The host interface and address allocator remain serialized for the entire
    // snapshot application, including removal of keys before address reuse.
    ruvia::task<wireguard::RuntimeStatus> reconcile(ruvia::web_worker_context& context, ruvia::stop_token stop = {}) {
        auto ownership = co_await VpnRuntimeService::claimHub(context, stop);
        // Persist the attempt while holding ownership: a crash or exception
        // cannot lose the retry or overwrite a newer reconciliation's schedule.
        co_await updateSchedule(context, "attempt");
        co_await VpnRuntimeService::lockAddressAllocation(ownership);
        if (hubEnabled_) {
            if (const auto config = co_await VpnHubKeyService::loadOrInitialize(context, fallback_)) {
                if (const auto handshakes = wireguard::controller().peerHandshakes(*config)) {
                    for (const auto& [publicKey, seconds] : *handshakes) {
                        if (seconds == 0 || seconds > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
                            continue;
                        }
                        co_await VpnRuntimeService::updatePeerHandshake(context, publicKey, static_cast<std::int64_t>(seconds));
                    }
                }
            }
        }
        const auto nextReclaimMs = co_await VpnRuntimeService::reclaimUnusedPeers(context);
        const auto demand = co_await VpnEdgeService::synchronizeEdgeDemand(context);
        const auto nextExpiryMs = demand.nextExpiryMs && nextReclaimMs
            ? std::optional<std::int64_t>(std::min(*demand.nextExpiryMs, *nextReclaimMs))
            : demand.nextExpiryMs ? demand.nextExpiryMs
                                  : nextReclaimMs;
        wireguard::RuntimeStatus result{ .supported = false,
                                         .configured = false,
                                         .code = "hub_disabled",
                                         .message = "WireGuard hub is disabled",
                                         .peerCount = 0 };
        if (hubEnabled_) {
            result = co_await applyHub(context);
        }
        // Missing configuration has no deadline: a configuration RPC will wake
        // the hub. Only an actual failed application creates a retry deadline.
        const bool retry = hubEnabled_ && result.supported && !result.configured && result.code != "hub_config_missing";
        co_await updateSchedule(context, retry ? "failed" : "complete", nextExpiryMs);
        co_await ownership.commit();
        co_return result;
    }

    ruvia::task<void> removePeer(ruvia::web_worker_context& context, std::string_view publicKey) {
        // Format-only validation: a key already on the interface must stay removable.
        if (!service::common::wireguard::validKey(publicKey)) {
            service::common::fail(10002, "WireGuard Peer 公钥无效", 400);
        }
        auto ownership = co_await VpnRuntimeService::claimHub(context);
        const auto config = co_await VpnHubKeyService::loadOrInitialize(context, fallback_);
        if (config) {
            const auto result = wireguard::controller().removePeer(*config, publicKey);
            if (result.supported && !result.configured) {
                service::common::fail(21005, "VPN Hub peer removal failed: " + result.message, 503);
            }
        }
        co_await ownership.commit();
    }

    static void appendList(std::string_view text, std::vector<std::string>& output) {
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

    // Apply the database view of active peers to the kernel interface and the
    // firewall, then record the handshakes the interface reports.
    ruvia::task<wireguard::RuntimeStatus> applyHub(ruvia::web_worker_context& context) {
        const auto config = co_await VpnHubKeyService::loadOrInitialize(context, fallback_);
        if (!config) {
            co_return wireguard::RuntimeStatus{ .supported = true,
                                                .configured = false,
                                                .code = "hub_config_missing",
                                                .message = "WireGuard Hub 配置尚未初始化",
                                                .peerCount = 0 };
        }
        auto& controller = wireguard::controller();
        auto result = controller.configure(*config);
        if (!result.configured) {
            co_return result;
        }
        const auto peers = co_await VpnRuntimeService::loadActivePeers(context);
        // Remove obsolete keys before assigning a recycled address to a new peer.
        // A failed inventory or removal must not grant access to a stale key.
        const auto currentPeers = controller.peerKeys(*config);
        if (!currentPeers) {
            co_return wireguard::RuntimeStatus{ .supported = true,
                                                .configured = false,
                                                .code = "peer_inventory_failed",
                                                .message = "Unable to read WireGuard peers before reconciliation" };
        }
        // Only managed keys are granted Hub access: an all-zero key can never
        // complete a handshake and would only hold an address and its routes.
        const auto grantable = [](const VpnRuntimeService::Peer& peer) {
            return service::common::wireguard::validManagedKey(peer.publicKey) && service::utils::network::parseIpv4(peer.assignedIpv4);
        };
        std::unordered_set<std::string> expected;
        for (const auto& peer : peers) {
            if (grantable(peer)) {
                expected.insert(peer.publicKey);
            }
        }
        for (const auto& publicKey : *currentPeers) {
            if (!expected.contains(publicKey)) {
                const auto removed = controller.removePeer(*config, publicKey);
                if (!removed.configured) {
                    co_return removed;
                }
            }
        }
        std::vector<firewall::ClientAccess> clients;
        std::vector<wireguard::Peer> configured;
        std::vector<std::string> expectedRoutes;
        for (const auto& record : peers) {
            if (!grantable(record)) {
                continue;
            }
            wireguard::Peer peer;
            peer.publicKey = record.publicKey;
            peer.allowedIps.emplace_back(record.assignedIpv4 + "/32");
            if (record.peerType == "edge") {
                firewall::ClientAccess client{ .assignedIpv4 = record.assignedIpv4 };
                appendList(record.sourceRoutes, client.sourceRoutes);
                peer.allowedIps.insert(peer.allowedIps.end(), client.sourceRoutes.begin(), client.sourceRoutes.end());
                appendList(record.allowedRoutes, client.allowedRoutes);
                clients.push_back(std::move(client));
            } else if (record.peerType == "windows") {
                firewall::ClientAccess client{ .assignedIpv4 = record.assignedIpv4 };
                appendList(record.allowedRoutes, client.allowedRoutes);
                appendList(record.edgeAddresses, client.edgeAddresses);
                clients.push_back(std::move(client));
            }
            expectedRoutes.insert(expectedRoutes.end(), peer.allowedIps.begin(), peer.allowedIps.end());
            configured.push_back(std::move(peer));
        }

        const auto firewallResult = firewall::apply(config->interfaceName, clients);
        if (!firewallResult.configured) {
            co_return wireguard::RuntimeStatus{ .supported = true,
                                                .configured = false,
                                                .code = "firewall_configure_failed",
                                                .message = firewallResult.message,
                                                .peerCount = 0 };
        }
        // Install the new address permissions before enabling its new key.
        // Recycled addresses must never inherit a previous client's firewall access.
        std::size_t configuredPeers = 0;
        for (const auto& peer : configured) {
            const auto peerResult = controller.upsertPeer(*config, peer);
            if (!peerResult.configured) {
                co_return peerResult;
            }
            ++configuredPeers;
        }
        const auto routeResult = controller.reconcileRoutes(*config, expectedRoutes);
        if (!routeResult.configured) {
            co_return routeResult;
        }
        if (const auto handshakes = controller.peerHandshakes(*config)) {
            for (const auto& [publicKey, seconds] : *handshakes) {
                if (seconds == 0 || seconds > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
                    continue;
                }
                co_await VpnRuntimeService::updatePeerHandshake(context, publicKey, static_cast<std::int64_t>(seconds));
            }
        }
        result.peerCount = configuredPeers;
        result.message = "WireGuard hub is configured";
        co_return result;
    }

    static std::string runtimeStatusJson(const wireguard::RuntimeStatus& result) {
        service::message::vpn::RuntimeStatus status;
        status.set<"platformSupported">(result.supported)
            .set<"configured">(result.configured)
            .set<"code">(result.code)
            .set<"message">(result.message)
            .set<"runtimePeerCount">(static_cast<std::int64_t>(result.peerCount));
        return service::message::rpc::encode(status);
    }

    const wireguard::HubConfig fallback_;
    const std::string instanceId_;
    const bool hubEnabled_{ true };
};

} // namespace service::vpn
