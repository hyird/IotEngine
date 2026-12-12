#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <edge.pb.h>
#include <exception>
#include <limits>
#include <memory>
#include <openssl/evp.h>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/blocking_pool.h>
#include <ruvia/crypto.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/http.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/message_rpc.h"
#include "service/common/message_vpn.h"
#include "service/common/redis_scope.h"
#include "service/common/secret_key.h"
#include "service/common/uuid.h"
#include "service/common/wireguard.h"
#include "service/common/worker.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.entity.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/projection/projection.entity.h"
#include "service/features/edge/session/session.service.h"
#include "service/features/live/live.service.h"
#include "service/features/vpn/firewall/firewall.transport.h"
#include "service/features/vpn/vpn.entity.h"
#include "service/features/vpn/wireguard/wireguard.config.h"
#include "service/features/vpn/wireguard/wireguard.transport.h"
#include "service/utils/crypto.h"
#include "service/utils/log.h"
#include "service/utils/network.h"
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
elseif action=='trigger' then
  local last=tonumber(redis.call('ZSCORE',KEYS[1],'auth_trigger') or '0')
  if last>0 and now-last<1000 then return 0 end
  redis.call('ZADD',KEYS[1],now,'auth_trigger',now,'retry')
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
local items=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf','9007199254740991','WITHSCORES')
for i=1,#items,2 do
  if items[i]~='auth_trigger' then return {now,tonumber(items[i+1]) or 0} end
end
return {now,0}
)lua";

// Leave the claimed member in place at a recovery deadline until reconciliation
// acknowledges the entire operation. An exception/crash never drops the work.
inline constexpr std::string_view kHubScheduleClaimScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local due=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',now)
local claimed=0
for _,member in ipairs(due) do
  if member~='auth_trigger' then
    redis.call('ZADD',KEYS[1],now+300000,member)
    claimed=1
  end
end
if claimed==0 then return 0 end
redis.call('PEXPIRE',KEYS[1],600000)
redis.call('PUBLISH',KEYS[2],'claimed')
return 1
)lua";

namespace feature_detail {

inline std::string rowText(const auto& row, std::size_t index) {
    return row[index].template as<std::string>().value_or(std::string{});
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
    static ruvia::task<std::vector<persistence::DeadlineSnapshot>> querySessionDeadlines(
        Context& context,
        const std::vector<std::string>& clientPeerIds
    ) {
        std::vector<persistence::DeadlineSnapshot> snapshots;
        if (clientPeerIds.empty()) {
            co_return snapshots;
        }
        std::vector<std::string> keys;
        keys.reserve(clientPeerIds.size());
        for (const auto& clientPeerId : clientPeerIds) {
            keys.push_back(service::message::vpn::desktopSessionKey(clientPeerId));
        }
        thread_local std::string deadlineSha1;
        const auto replies = co_await service::utils::redis::evalShaPipeline(
            redis(context),
            deadlineSha1,
            kDesktopSessionDeadlineScript,
            "desktop VPN deadline",
            [&](auto& batch, std::string_view sha) {
                for (const auto& key : keys) {
                    const std::string_view keySpan[]{ key };
                    batch.eval_sha(sha, keySpan, std::span<const std::string_view>{});
                }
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

    template <typename Context, typename Database>
    static ruvia::task<DesktopDemand> desktopDemand(Context& context, Database& database) {
        using Access = persistence::VpnEffectiveEdgeAccessEntity;
        using Peer = persistence::VpnPeerEntity;
        auto selectionsBuilder = database.template repository<persistence::VpnEffectiveEdgeAccessEntity>().query_builder("access");
        selectionsBuilder.select({ { "edge_peer_id", (ruvia::db_expr::table_column("access", Access::column<"edge_peer_id">().name())).cast(ruvia::db_data_type::text) }, { "peer_id", (ruvia::db_expr::table_column("access", Access::column<"peer_id">().name())).cast(ruvia::db_data_type::text) } }).template join<persistence::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", ruvia::db_expr::table_column("peer", Peer::column<"id">().name()) == ruvia::db_expr::table_column("access", Access::column<"peer_id">().name())).and_where(ruvia::db_expr::table_column("peer", Peer::column<"client_managed">().name()).is_true()).and_where(ruvia::db_expr::table_column("peer", Peer::column<"peer_type">().name()) == ruvia::db_expr::value("windows"));
        const auto rows = co_await selectionsBuilder.get_raw_many();
        std::vector<std::string> uniqueClientIds;
        std::unordered_set<std::string> seenClientIds;
        for (const auto& row : rows) {
            const auto clientPeerId = feature_detail::rowText(row, 1);
            if (seenClientIds.insert(clientPeerId).second) {
                uniqueClientIds.push_back(clientPeerId);
            }
        }
        const auto snapshots = co_await querySessionDeadlines(context, uniqueClientIds);
        DesktopDemand demand;
        std::unordered_set<std::string> activeClients;
        for (std::size_t index = 0; index < uniqueClientIds.size(); ++index) {
            const auto& snapshot = snapshots[index];
            if (snapshot.deadlineMs > snapshot.redisNowMs) {
                activeClients.insert(uniqueClientIds[index]);
                demand.nextExpiryMs = demand.nextExpiryMs ? std::min(*demand.nextExpiryMs, snapshot.deadlineMs) : snapshot.deadlineMs;
            }
        }
        for (const auto& row : rows) {
            const auto edgePeerId = feature_detail::rowText(row, 0);
            const auto clientPeerId = feature_detail::rowText(row, 1);
            if (activeClients.contains(clientPeerId)) {
                demand.edgePeers.insert(edgePeerId);
            }
        }
        co_return demand;
    }

    template <typename Context>
    static ruvia::task<DesktopDemand> desktopDemand(Context& context) {
        auto database = db(context);
        co_return co_await desktopDemand(context, database);
    }

    // Reclaim client-managed Windows peers that have no live SSE session and
    // whose idle grace window has elapsed. Caller must hold kVpnAddressAllocation.
    template <typename Context>
    static ruvia::task<std::optional<std::int64_t>> reclaimUnusedPeers(Context& context) {
        using Op = ruvia::db_binary_operator;
        using Peer = persistence::VpnPeerEntity;
        const auto edgeRevokedIdleMs = (ruvia::db_expr::call(
                                            "floor",
                                            { ruvia::db_expr::binary(
                                                ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::binary(ruvia::db_expr::call("now"), Op::subtract, ruvia::db_expr::column(Peer::column<"updated_at">().name())))),
                                                Op::multiply,
                                                ruvia::db_expr::value(1000)
                                            ) }
                                        ))
                                           .cast(ruvia::db_data_type::big_int);
        auto staleEdgeBuilder = db(context).template repository<persistence::VpnPeerEntity>().delete_builder();
        staleEdgeBuilder
            .where(ruvia::db_expr::column(Peer::column<"peer_type">().name()) == ruvia::db_expr::value("edge"))
            .and_where(ruvia::db_expr::column(Peer::column<"status">().name()) == ruvia::db_expr::value("revoked"))
            .and_where(edgeRevokedIdleMs >= ruvia::db_expr::value(service::message::vpn::kDesktopSessionLeaseMs));
        if ((co_await staleEdgeBuilder.execute()).affected_rows() > 0) {
            co_await service::live::notifyOutboxIfWorker(context);
        }

        const auto updatedIdleMs = (ruvia::db_expr::call(
                                        "floor",
                                        { ruvia::db_expr::binary(
                                            ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::binary(ruvia::db_expr::call("now"), Op::subtract, ruvia::db_expr::column(Peer::column<"updated_at">().name())))),
                                            Op::multiply,
                                            ruvia::db_expr::value(1000)
                                        ) }
                                    ))
                                       .cast(ruvia::db_data_type::big_int);
        const auto handshakeIdleMs = (ruvia::db_expr::call(
                                          "floor",
                                          { ruvia::db_expr::binary(
                                              ruvia::pg_expr::extract(
                                                  ruvia::pg_date_part::epoch,
                                                  ruvia::db_expr::binary(
                                                      ruvia::db_expr::call("now"),
                                                      Op::subtract,
                                                      ruvia::db_expr::coalesce({ ruvia::db_expr::column(Peer::column<"last_handshake_at">().name()), ruvia::db_expr::column(Peer::column<"updated_at">().name()) })
                                                  )
                                              ),
                                              Op::multiply,
                                              ruvia::db_expr::value(1000)
                                          ) }
                                      ))
                                         .cast(ruvia::db_data_type::big_int);
        auto peersBuilder = db(context).template repository<persistence::VpnPeerEntity>().query_builder();
        peersBuilder
            .select({ { "id", (ruvia::db_expr::column(Peer::column<"id">().name())).cast(ruvia::db_data_type::text) }, { "updated_idle_ms", updatedIdleMs }, { "handshake_idle_ms", handshakeIdleMs }, { "has_handshake", ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(Peer::column<"last_handshake_at">().name())) } })
            .where(ruvia::db_expr::column(Peer::column<"peer_type">().name()) == ruvia::db_expr::value("windows"))
            .and_where(ruvia::db_expr::column(Peer::column<"client_managed">().name()).is_true())
            .and_where(ruvia::db_expr::column(Peer::column<"status">().name()) != ruvia::db_expr::value("revoked"));
        const auto rows = co_await peersBuilder.get_raw_many();
        if (rows.empty()) {
            co_return std::nullopt;
        }
        std::vector<std::string> peerIds;
        peerIds.reserve(rows.size());
        for (const auto& row : rows) {
            peerIds.push_back(feature_detail::rowText(row, 0));
        }
        const auto snapshots = co_await querySessionDeadlines(context, peerIds);

        std::optional<std::int64_t> nextExpiryMs;
        std::vector<ruvia::db_expr> expiredPeerIds;
        constexpr std::int64_t kHandshakeGraceMs = service::message::vpn::kDesktopSessionLeaseMs * 4;
        for (std::size_t index = 0; index < rows.size(); ++index) {
            const auto& row = rows[index];
            const auto& snapshot = snapshots[index];
            if (snapshot.deadlineMs > snapshot.redisNowMs) {
                nextExpiryMs = nextExpiryMs ? std::min(*nextExpiryMs, snapshot.deadlineMs) : snapshot.deadlineMs;
                continue;
            }
            const auto updatedIdle = row[1].template as<std::int64_t>().value_or(0);
            const auto handshakeIdle = row[2].template as<std::int64_t>().value_or(0);
            const bool hasHandshake = row[3].template as<bool>().value_or(false);
            const auto updatedRemaining = service::message::vpn::kDesktopSessionLeaseMs - std::max<std::int64_t>(0, updatedIdle);
            const auto handshakeRemaining = hasHandshake ? kHandshakeGraceMs - std::max<std::int64_t>(0, handshakeIdle) : std::int64_t{ 0 };
            const auto remainingMs = std::max(updatedRemaining, handshakeRemaining);
            if (remainingMs <= 0) {
                expiredPeerIds.push_back((ruvia::db_expr::value(peerIds[index])).cast(ruvia::db_data_type::uuid));
            } else {
                const auto expiryMs = snapshot.redisNowMs + remainingMs;
                nextExpiryMs = nextExpiryMs ? std::min(*nextExpiryMs, expiryMs) : expiryMs;
            }
        }
        if (!expiredPeerIds.empty()) {
            auto revokeBuilder = db(context).template repository<persistence::VpnPeerEntity>().update_builder();
            revokeBuilder
                .set(Peer::column<"status">().set("revoked"))
                .set(Peer::column<"revoked_at">().set_now())
                .set(Peer::column<"updated_at">().set_now())
                .where(ruvia::db_expr::binary(ruvia::db_expr::column(Peer::column<"id">().name()), Op::in, ruvia::db_expr::list(expiredPeerIds)).is_true())
                .and_where(ruvia::db_expr::column(Peer::column<"status">().name()) != ruvia::db_expr::value("revoked"));
            (void)co_await revokeBuilder.execute();
            co_await service::live::notifyOutboxIfWorker(context);
        }
        co_return nextExpiryMs;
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
        using Route = persistence::VpnRouteEntity;
        using RouteAccess = persistence::VpnEffectiveRouteAccessEntity;
        using EdgeAccess = persistence::VpnEffectiveEdgeAccessEntity;
        using PeerRow = persistence::VpnPeerEntity;
        using Network = persistence::VpnNetworkEntity;
        ruvia::db_query routes;
        const std::vector<ruvia::db_order_term> routeOrder{
            { ruvia::db_expr::table_column("r", Route::column<"virtual_cidr">().name()) }
        };
        routes
            .select(ruvia::pg_expr::ordered_aggregate("string_agg", { ruvia::db_expr::table_column("r", Route::column<"virtual_cidr">().name()), ruvia::db_expr::value(", ") }, routeOrder))
            .from(persistence::VpnRouteEntity::table_name(), "r")
            .and_where(ruvia::db_expr::table_column("r", Route::column<"edge_peer_id">().name()) == ruvia::db_expr::table_column("p", PeerRow::column<"id">().name()))
            .and_where(ruvia::db_expr::table_column("r", Route::column<"enabled">().name()));
        ruvia::db_query allowed;
        const std::vector<ruvia::db_order_term> allowedOrder{
            { ruvia::db_expr::table_column("access", RouteAccess::column<"virtual_cidr">().name()) }
        };
        allowed
            .select(ruvia::pg_expr::ordered_aggregate("string_agg", { ruvia::db_expr::table_column("access", RouteAccess::column<"virtual_cidr">().name()), ruvia::db_expr::value(", ") }, allowedOrder))
            .from(persistence::VpnEffectiveRouteAccessEntity::table_name(), "access")
            .and_where(ruvia::db_expr::table_column("access", RouteAccess::column<"peer_id">().name()) == ruvia::db_expr::table_column("p", PeerRow::column<"id">().name()));
        ruvia::db_query addresses;
        const std::vector<ruvia::db_order_term> addressOrder{
            { ruvia::db_expr::table_column("access", EdgeAccess::column<"edge_address">().name()) }
        };
        addresses
            .select(ruvia::pg_expr::ordered_aggregate("string_agg", { ruvia::db_expr::table_column("access", EdgeAccess::column<"edge_address">().name()), ruvia::db_expr::value(", ") }, addressOrder))
            .from(persistence::VpnEffectiveEdgeAccessEntity::table_name(), "access")
            .and_where(ruvia::db_expr::table_column("access", EdgeAccess::column<"peer_id">().name()) == ruvia::db_expr::table_column("p", PeerRow::column<"id">().name()));
        auto peersQueryBuilder = db(context).template repository<persistence::VpnPeerEntity>().query_builder("p");
        peersQueryBuilder.select({ { "public_key", ruvia::db_expr::table_column("p", PeerRow::column<"public_key">().name()) } }).add_select({ { "assigned_ipv4", ruvia::db_expr::call("host", { ruvia::db_expr::table_column("p", PeerRow::column<"assigned_ipv4">().name()) }) } }).add_select({ { "peer_type", ruvia::db_expr::table_column("p", PeerRow::column<"peer_type">().name()) } }).add_select({ { "value3", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(routes), ruvia::db_expr::value("") }) } }).add_select({ { "value4", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(allowed), ruvia::db_expr::value("") }) } }).add_select({ { "value5", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(addresses), ruvia::db_expr::value("") }) } }).template join<persistence::VpnNetworkEntity>(ruvia::db_join_type::inner, "n", ruvia::db_expr::table_column("n", Network::column<"id">().name()) == ruvia::db_expr::table_column("p", PeerRow::column<"network_id">().name())).and_where(ruvia::db_expr::table_column("p", PeerRow::column<"status">().name()) == ruvia::db_expr::value("active")).and_where(ruvia::db_expr::table_column("n", Network::column<"status">().name()) == ruvia::db_expr::value("enabled")).and_where(ruvia::db_expr::table_column("n", Network::column<"deleted_at">().name()).is_null()).and_where(ruvia::db_expr::table_column("p", PeerRow::column<"public_key">().name()) != ruvia::db_expr::value("")).and_where(ruvia::db_expr::table_column("p", PeerRow::column<"client_managed">().name()).is_false() || ruvia::db_expr::call("vpn_desktop_user_authorized", { ruvia::db_expr::table_column("p", PeerRow::column<"user_id">().name()) }).is_true()).add_order_by(ruvia::db_expr::table_column("p", PeerRow::column<"id">().name()));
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
    static ruvia::task<void> updatePeerHandshakes(
        Context& context,
        const std::unordered_map<std::string, std::uint64_t>& handshakes
    ) {
        using Op = ruvia::db_binary_operator;
        using PeerRow = persistence::VpnPeerEntity;
        const auto publicKeyCol = ruvia::db_expr::column(PeerRow::column<"public_key">().name());
        std::vector<ruvia::db_case_branch> branches;
        std::vector<ruvia::db_expr> publicKeys;
        branches.reserve(handshakes.size());
        publicKeys.reserve(handshakes.size());
        for (const auto& [publicKey, seconds] : handshakes) {
            if (seconds == 0 || seconds > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
                continue;
            }
            const auto timestamp =
                ruvia::db_expr::call("to_timestamp", { (ruvia::db_expr::value(static_cast<std::int64_t>(seconds))).cast(ruvia::db_data_type::double_) });
            branches.push_back({ publicKeyCol == ruvia::db_expr::value(publicKey), timestamp });
            publicKeys.push_back(ruvia::db_expr::value(publicKey));
        }
        if (branches.empty()) {
            co_return;
        }
        const auto targetTimestamp = ruvia::db_expr::case_when(branches);
        const auto handshakeCol = ruvia::db_expr::column(PeerRow::column<"last_handshake_at">().name());
        auto handshakeBuilder = db(context).template repository<persistence::VpnPeerEntity>().update_builder();
        handshakeBuilder
            .set(PeerRow::column<"last_handshake_at">().set(targetTimestamp))
            .set(PeerRow::column<"updated_at">().set_now())
            .where(ruvia::db_expr::binary(publicKeyCol, Op::in, ruvia::db_expr::list(publicKeys)).is_true())
            .and_where(ruvia::db_expr::column(PeerRow::column<"status">().name()) == ruvia::db_expr::value("active"))
            .and_where(handshakeCol.is_null() || handshakeCol < targetTimestamp);
        if ((co_await handshakeBuilder.execute()).affected_rows() > 0) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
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
        publicKey = ruvia::base64_encode(std::as_bytes(std::span(publicBytes)));
        return true;
    }

    static bool generateKeyPair(std::string& privateKey, std::string& publicKey) {
        service::common::wireguard::Key privateBytes{};
        if (!ruvia::fill_random_bytes(std::as_writable_bytes(std::span(privateBytes)))) {
            return false;
        }
        privateKey = ruvia::base64_encode(std::as_bytes(std::span(privateBytes)));
        return service::common::wireguard::validManagedKey(privateKey) && derivePublicKey(privateKey, publicKey);
    }

    // The Hub private key must be a managed key: an all-zero key is public
    // knowledge and would let anyone impersonate the Hub.
    template <typename Context>
    static ruvia::task<std::optional<wireguard::HubConfig>> loadOrInitialize(Context& context, const wireguard::HubConfig& fallback) {
        using Network = persistence::VpnNetworkEntity;
        bool persisted = false;
        auto loaded = co_await db(context).in_transaction([&context, &fallback, &persisted](ruvia::db_transaction& transaction) -> ruvia::task<std::optional<wireguard::HubConfig>> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnDefaultNetwork);
            auto networkBuilder = transaction.template repository<persistence::VpnNetworkEntity>().query_builder();
            networkBuilder.select({ { "hub_private_key", ruvia::db_expr::column(Network::column<"hub_private_key">().name()) }, { "hub_public_key", ruvia::db_expr::column(Network::column<"hub_public_key">().name()) }, { "hub_endpoint", ruvia::db_expr::column(Network::column<"hub_endpoint">().name()) }, { "hub_listen_port", ruvia::db_expr::column(Network::column<"hub_listen_port">().name()) } }).and_where(ruvia::db_expr::column(Network::column<"id">().name()) == (ruvia::db_expr::value(service::message::vpn::kDefaultNetworkId)).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(Network::column<"name">().name()) == ruvia::db_expr::value(service::message::vpn::kDefaultNetworkName)).and_where(ruvia::db_expr::column(Network::column<"status">().name()) == ruvia::db_expr::value("enabled")).and_where(ruvia::db_expr::column(Network::column<"deleted_at">().name()).is_null()).limit(1).lock({ .mode_ = ruvia::db_row_lock::update });
            const auto rows = co_await networkBuilder.get_raw_many();
            if (rows.empty()) {
                if (!service::common::wireguard::validManagedKey(fallback.privateKey)) {
                    co_return std::nullopt;
                }
                co_return fallback;
            }

            auto config = fallback;
            const auto storedPrivateKey = feature_detail::rowText(rows.front(), 0);
            const auto storedPublicKey = feature_detail::rowText(rows.front(), 1);
            const auto storedEndpoint = feature_detail::rowText(rows.front(), 2);
            const auto storedPort = rows.front()[3].template as<std::int64_t>();
            config.endpoint = storedEndpoint.empty() ? fallback.endpoint : storedEndpoint;
            config.listenPort = storedPort && *storedPort > 0 && *storedPort <= 65535 ? static_cast<std::uint16_t>(*storedPort)
                                                                                      : fallback.listenPort;

            const auto masterKey = service::common::masterSecretKey(context);
            const std::string keyAad = "vpn_network:hub_private_key:" + std::string(service::message::vpn::kDefaultNetworkId);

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
                const auto decrypted = service::utils::decryptSecret(masterKey, keyAad, storedPrivateKey);
                if (!decrypted || !service::common::wireguard::validManagedKey(*decrypted) ||
                    !derivePublicKey(*decrypted, config.publicKey)) {
                    co_return std::nullopt;
                }
                config.privateKey = *decrypted;
                persist = storedPublicKey != config.publicKey;
            }
            if (storedEndpoint.empty() && !fallback.endpoint.empty()) {
                persist = true;
            }
            if (!storedPort || *storedPort != config.listenPort) {
                persist = true;
            }

            if (persist) {
                const auto encryptedPrivateKey = service::common::encryptPersistedSecret(masterKey, keyAad, config.privateKey);
                auto updateBuilder = transaction.template repository<persistence::VpnNetworkEntity>().update_builder();
                updateBuilder.set(Network::column<"hub_private_key">().set(encryptedPrivateKey)).set(Network::column<"hub_public_key">().set(config.publicKey)).set(Network::column<"hub_endpoint">().set(config.endpoint)).set(Network::column<"hub_listen_port">().set(static_cast<int>(config.listenPort))).set(Network::column<"updated_at">().set_now()).and_where(ruvia::db_expr::column(Network::column<"id">().name()) == (ruvia::db_expr::value(service::message::vpn::kDefaultNetworkId)).cast(ruvia::db_data_type::uuid));
                (void)co_await updateBuilder.execute();
                persisted = true;
            }
            co_return config;
        });
        if (persisted) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
        co_return loaded;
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
        co_await db(context, "coordination").in_transaction([&context, peerId, networkId, edgeNodeId, actorId](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
            co_await syncEdgeBridgeRoutes(transaction, peerId, networkId, edgeNodeId, actorId, context.template worker_state<service::common::UuidV7State>());
        });
        co_await service::live::notifyOutboxIfWorker(context);
    }

    struct ActivatedPeer final {
        std::string peerId;
        std::string networkId;
        std::string networkOwner;
    };

    // Install the key an approved EdgeNode reported on its non-revoked edge peers.
    template <typename Context>
    static ruvia::task<std::vector<ActivatedPeer>> activateEdgePeers(Context& context, std::string_view nodeId, std::string_view publicKey) {
        using PeerRow = persistence::VpnPeerEntity;
        using Network = persistence::VpnNetworkEntity;
        auto activatedBuilder = db(context).template repository<persistence::VpnPeerEntity>().update_builder("p");
        ruvia::pg_write_query_builder(activatedBuilder.set(PeerRow::column<"public_key">().set(publicKey)).set(PeerRow::column<"status">().set(std::string_view{ "active" })).set(PeerRow::column<"updated_at">().set_now())).template update_from<persistence::VpnNetworkEntity>("n").builder().where(ruvia::db_expr::table_column("p", PeerRow::column<"peer_type">().name()) == ruvia::db_expr::value(std::string_view{ "edge" })).and_where(ruvia::db_expr::table_column("p", PeerRow::column<"edge_node_id">().name()) == (ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::table_column("p", PeerRow::column<"status">().name()) != ruvia::db_expr::value(std::string_view{ "revoked" })).and_where(ruvia::db_expr::table_column("n", Network::column<"id">().name()) == ruvia::db_expr::table_column("p", PeerRow::column<"network_id">().name())).returning({ { "id", (ruvia::db_expr::table_column("p", PeerRow::column<"id">().name())).cast(ruvia::db_data_type::text) }, { "network_id", (ruvia::db_expr::table_column("p", PeerRow::column<"network_id">().name())).cast(ruvia::db_data_type::text) }, { "created_by", (ruvia::db_expr::table_column("n", Network::column<"created_by">().name())).cast(ruvia::db_data_type::text) } });
        const auto rows = co_await activatedBuilder.get_raw_many();
        std::vector<ActivatedPeer> peers;
        peers.reserve(rows.size());
        for (const auto& row : rows) {
            peers.push_back(ActivatedPeer{ feature_detail::rowText(row, 0), feature_detail::rowText(row, 1), feature_detail::rowText(row, 2) });
        }
        if (!peers.empty()) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
        co_return peers;
    }

    // Project a terminal Edge VPN configuration result onto the peer's routes.
    // Only the newest revision of an enabled configuration changes route state:
    // an on-demand stop changes tunnel runtime only, and preallocated mappings
    // remain available to desktop discovery and the next enabled client.
    template <typename Context>
    static ruvia::task<void> applyConfigResult(Context& context, const service::message::vpn::EdgeConfigResult& result) {
        if (!result.get<"enabled">()) {
            co_return;
        }
        using Route = persistence::VpnRouteEntity;
        using PeerRow = persistence::VpnPeerEntity;
        const auto peerId = result.get<"peerId">().view();
        ruvia::db_query revision;
        revision.select(ruvia::db_expr::column(PeerRow::column<"config_revision">().name()))
            .from(persistence::VpnPeerEntity::table_name())
            .where(ruvia::db_expr::column(PeerRow::column<"id">().name()) == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid));
        const auto applied = result.get<"applied">();
        const auto status =
            applied ? ruvia::db_expr::case_when(
                          { { ruvia::db_expr::table_column("route", Route::column<"enabled">().name()),
                              (ruvia::db_expr::value(std::string_view{ "active" })).cast(ruvia::db_data_type::text) } },
                          (ruvia::db_expr::value(std::string_view{ "disabled" })).cast(ruvia::db_data_type::text)
                      )
                    : (ruvia::db_expr::value(std::string_view{ "error" })).cast(ruvia::db_data_type::text);
        const auto lastError = applied ? std::string_view{} : result.get<"errorMessage">().view();
        auto updateBuilder = db(context).template repository<persistence::VpnRouteEntity>().update_builder("route");
        updateBuilder.set(Route::column<"status">().set(status)).set(Route::column<"last_error">().set((ruvia::db_expr::value(lastError)).cast(ruvia::db_data_type::text))).set(Route::column<"updated_at">().set_now()).where(ruvia::db_expr::table_column("route", Route::column<"edge_peer_id">().name()) == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::subquery(revision) == (ruvia::db_expr::value(result.get<"configVersion">())).cast(ruvia::db_data_type::big_int));
        if ((co_await updateBuilder.execute()).affected_rows() > 0) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
    }

    // Queue a complete, versioned VPN configuration for an Edge peer. The actor
    // is optional for background projection: in that case the VPN network owner
    // is used so edge_task.created_by remains a valid audit subject.
    template <typename Context>
    static ruvia::task<void> queueEdgeConfig(
        Context& c,
        std::string_view peerId,
        std::string_view actorId = {},
        const DesktopDemand* preloadedDemand = nullptr
    ) {
        using Op = ruvia::db_binary_operator;
        using PeerRow = persistence::VpnPeerEntity;
        using Network = persistence::VpnNetworkEntity;
        using Route = persistence::VpnRouteEntity;
        using Node = service::edge::persistence::EdgeNodeEntity;
        using Task = service::edge::persistence::EdgeTaskEntity;

        // Capability reports and desktop demand changes may arrive on different
        // Workers. Serialize revisions without sharing their connections or state.
        struct Dispatch final {
            std::string nodeId;
            std::string wire;
        };

        const auto dispatch = co_await db(c, "coordination").in_transaction([&c, peerId, actorId, preloadedDemand](ruvia::db_transaction& configuration) -> ruvia::task<std::optional<Dispatch>> {
            co_await ruvia::pg_transaction(configuration).advisory_lock(peerId, service::message::lock::kVpnEdgeConfigSeed);
            const auto capability = ruvia::db_expr::call(
                "lower",
                { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(ruvia::db_expr::table_column("e", Node::column<"capability">().name()), "vpn"), "supportsVpn"), ruvia::db_expr::value("") }) }
            );
            auto peerBuilder = configuration.template repository<persistence::VpnPeerEntity>().query_builder("p");
            peerBuilder.select({ { "id", ruvia::db_expr::table_column("p", PeerRow::column<"id">().name()) }, { "network_id", ruvia::db_expr::table_column("p", PeerRow::column<"network_id">().name()) }, { "edge_node_id", ruvia::db_expr::table_column("p", PeerRow::column<"edge_node_id">().name()) }, { "assigned_ipv4", ruvia::db_expr::call("host", { ruvia::db_expr::table_column("p", PeerRow::column<"assigned_ipv4">().name()) }) }, { "config_revision", ruvia::db_expr::table_column("p", PeerRow::column<"config_revision">().name()) }, { "status", ruvia::db_expr::table_column("p", PeerRow::column<"status">().name()) }, { "hub_public_key", ruvia::db_expr::table_column("n", Network::column<"hub_public_key">().name()) }, { "hub_endpoint", ruvia::db_expr::table_column("n", Network::column<"hub_endpoint">().name()) }, { "hub_listen_port", ruvia::db_expr::table_column("n", Network::column<"hub_listen_port">().name()) }, { "created_by", (ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("n", Network::column<"created_by">().name()), ruvia::db_expr::table_column("e", Node::column<"approved_by">().name()) })).cast(ruvia::db_data_type::text) }, { "value10", ruvia::db_expr::table_column("n", Network::column<"status">().name()) } }).template join<Network>(ruvia::db_join_type::inner, "n", ruvia::db_expr::table_column("n", Network::column<"id">().name()) == ruvia::db_expr::table_column("p", PeerRow::column<"network_id">().name())).template join<Node>(ruvia::db_join_type::inner, "e", ruvia::db_expr::table_column("e", Node::column<"id">().name()) == ruvia::db_expr::table_column("p", PeerRow::column<"edge_node_id">().name())).and_where(ruvia::db_expr::table_column("p", PeerRow::column<"id">().name()) == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::table_column("p", PeerRow::column<"peer_type">().name()) == ruvia::db_expr::value("edge")).and_where(ruvia::db_expr::table_column("e", Node::column<"enrollment_status">().name()) == ruvia::db_expr::value("approved")).and_where(ruvia::db_expr::binary(capability, Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("true"), ruvia::db_expr::value("t"), ruvia::db_expr::value("1") })).is_true()).limit(1);
            const auto rows = co_await peerBuilder.get_raw_many();
            if (rows.empty()) {
                co_return std::nullopt;
            }

            auto nodeId = feature_detail::rowText(rows.front(), 2);
            auto routesBuilder = configuration.template repository<persistence::VpnRouteEntity>().query_builder();
            routesBuilder.select({ { "id", (ruvia::db_expr::column(Route::column<"id">().name())).cast(ruvia::db_data_type::text) }, { "virtual_cidr", ruvia::db_expr::column(Route::column<"virtual_cidr">().name()) }, { "target_cidr", ruvia::db_expr::column(Route::column<"target_cidr">().name()) }, { "mode", ruvia::db_expr::column(Route::column<"mode">().name()) }, { "nat_mode", ruvia::db_expr::column(Route::column<"nat_mode">().name()) }, { "enabled", ruvia::db_expr::column(Route::column<"enabled">().name()) } }).and_where(ruvia::db_expr::column(Route::column<"edge_peer_id">().name()) == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid)).add_order_by(ruvia::db_expr::column(Route::column<"virtual_cidr">().name())).limit(16);
            const auto routeRows = co_await routesBuilder.get_raw_many();
            auto& uuidState = c.template worker_state<service::common::UuidV7State>();
            const auto requestId = service::utils::nextUuid(uuidState);
            std::uint8_t requestBytes[16]{};
            if (!service::common::uuidBytes(requestId, requestBytes)) {
                co_return std::nullopt;
            }
            auto envelope = service::edge::protocol::outbound(service::utils::nextUuid(uuidState), service::message::utcNowMilliseconds(), c.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
            auto* request = envelope.mutable_vpn_config_request();
            request->set_request_id(service::edge::protocol::bytes(requestBytes, sizeof(requestBytes)));
            const auto nextVersion = rows.front()[4].template as<std::int64_t>().value_or(0) + 1;
            request->set_config_version(static_cast<std::uint64_t>(nextVersion));
            const auto revoked = feature_detail::rowText(rows.front(), 5) == "revoked";
            const auto networkDisabled = feature_detail::rowText(rows.front(), 10) != "enabled";
            std::optional<DesktopDemand> loadedDemand;
            if (preloadedDemand == nullptr) {
                loadedDemand = co_await VpnRuntimeService::desktopDemand(c, configuration);
            }
            const auto& demand = preloadedDemand != nullptr ? *preloadedDemand : *loadedDemand;
            request->set_enabled(!revoked && !networkDisabled && demand.edgePeers.contains(std::string(peerId)));
            request->set_hub_public_key(feature_detail::rowText(rows.front(), 6));
            request->set_hub_endpoint(feature_detail::rowText(rows.front(), 7));
            request->set_hub_listen_port(static_cast<std::uint32_t>(rows.front()[8].template as<std::int64_t>().value_or(51820)));
            request->set_edge_address(feature_detail::rowText(rows.front(), 3) + "/32");
            if (request->enabled()) {
                for (const auto& row : routeRows) {
                    auto* route = request->add_routes();
                    route->set_route_id(feature_detail::rowText(row, 0));
                    route->set_virtual_cidr(feature_detail::rowText(row, 1));
                    route->set_target_cidr(feature_detail::rowText(row, 2));
                    route->set_mode(feature_detail::rowText(row, 3));
                    route->set_nat_mode(feature_detail::rowText(row, 4));
                    route->set_enabled(row[5].template as<bool>().value_or(false));
                }
            }
            auto wire = service::edge::protocol::encode(envelope);
            if (wire.empty()) {
                co_return std::nullopt;
            }
            const auto createdBy = actorId.empty() ? feature_detail::rowText(rows.front(), 9) : std::string(actorId);
            if (createdBy.empty()) {
                co_return std::nullopt;
            }
            ruvia::db_query superseded;
            superseded.update(Task::table_name())
                .set(Task::column<"status">().set("failed"))
                .set(Task::column<"result">().set(ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("configVersion")).cast(ruvia::db_data_type::text), ruvia::pg_expr::json_get_text(ruvia::db_expr::column(Task::column<"request">().name()), "configVersion"), (ruvia::db_expr::value("errorCode")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value("superseded")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value("errorMessage")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value("superseded by newer VPN configuration")).cast(ruvia::db_data_type::text) })))
                .set(Task::column<"updated_at">().set_now())
                .set(Task::column<"completed_at">().set_now())
                .and_where(ruvia::db_expr::column(Task::column<"node_id">().name()) == (ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid))
                .and_where(ruvia::db_expr::column(Task::column<"task_type">().name()) == ruvia::db_expr::value("vpn"))
                .and_where(ruvia::db_expr::binary(ruvia::db_expr::column(Task::column<"status">().name()), Op::not_in, ruvia::db_expr::list({ ruvia::db_expr::value("succeeded"), ruvia::db_expr::value("failed") })))
                .and_where(ruvia::pg_expr::json_get_text(ruvia::db_expr::column(Task::column<"request">().name()), "peerId") == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::text));
            auto taskBuilder = configuration.template repository<Task>().insert_builder();
            const std::array<std::string_view, 5> taskColumns{ Task::column<"id">().name(), Task::column<"node_id">().name(), Task::column<"task_type">().name(), Task::column<"request">().name(), Task::column<"created_by">().name() };
            ruvia::db_values_builder taskValues(taskColumns);
            taskBuilder.with("superseded", superseded);
            taskValues.row({ (ruvia::db_expr::value(requestId)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(nodeId)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value("vpn"), ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("peerId")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::text), (ruvia::db_expr::value("configVersion")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(nextVersion)).cast(ruvia::db_data_type::big_int), (ruvia::db_expr::value("enabled")).cast(ruvia::db_data_type::text), (ruvia::db_expr::value(request->enabled())).cast(ruvia::db_data_type::boolean) }), (ruvia::db_expr::value(createdBy)).cast(ruvia::db_data_type::uuid) });
            taskBuilder.insert_from(taskColumns, taskValues.query());
            (void)co_await taskBuilder.execute();
            auto revisionBuilder = configuration.template repository<persistence::VpnPeerEntity>().update_builder();
            revisionBuilder.set(PeerRow::column<"config_revision">().set(nextVersion)).set(PeerRow::column<"updated_at">().set_now()).and_where(ruvia::db_expr::column(PeerRow::column<"id">().name()) == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid));
            (void)co_await revisionBuilder.execute();
            co_return Dispatch{ std::move(nodeId), std::move(wire) };
        });
        if (dispatch) {
            co_await service::live::notifyOutboxIfWorker(c);
            co_await service::edge::dispatch::enqueue(redis(c), c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, dispatch->nodeId, dispatch->wire);
        }
    }

    // Queue a configuration for every edge peer whose last requested enabled
    // state differs from the given desktop demand. An unchanged demand sends
    // nothing, so repeated calls are idempotent. The caller must not hold a
    // "coordination" connection: each queued configuration acquires one.
    template <typename Context>
    static ruvia::task<void> synchronizeEdgeDemand(Context& context, const DesktopDemand& demand) {
        using Op = ruvia::db_binary_operator;
        using PeerRow = persistence::VpnPeerEntity;
        using Task = service::edge::persistence::EdgeTaskEntity;
        ruvia::db_query latest;
        latest
            .select(ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("task", Task::column<"request">().name()), "enabled"))
            .from(Task::table_name(), "task")
            .and_where(ruvia::db_expr::table_column("task", Task::column<"task_type">().name()) == ruvia::db_expr::value("vpn"))
            .and_where(ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("task", Task::column<"request">().name()), "peerId") == (ruvia::db_expr::table_column("peer", PeerRow::column<"id">().name())).cast(ruvia::db_data_type::text))
            .add_order_by(ruvia::db_expr::table_column("task", Task::column<"created_at">().name()), ruvia::order_direction::desc)
            .add_order_by(ruvia::db_expr::table_column("task", Task::column<"id">().name()), ruvia::order_direction::desc)
            .limit(1);
        auto peersBuilder = db(context).template repository<persistence::VpnPeerEntity>().query_builder("peer");
        peersBuilder.select({ { "id", (ruvia::db_expr::table_column("peer", PeerRow::column<"id">().name())).cast(ruvia::db_data_type::text) } }).add_select({ { "value1", ruvia::db_expr::subquery(latest) } }).and_where(ruvia::db_expr::table_column("peer", PeerRow::column<"peer_type">().name()) == ruvia::db_expr::value("edge"));
        const auto rows = co_await peersBuilder.get_raw_many();
        for (const auto& row : rows) {
            const auto peerId = feature_detail::rowText(row, 0);
            const auto previous = feature_detail::rowText(row, 1);
            const auto desired = demand.edgePeers.contains(peerId) ? "true" : "false";
            if (previous != desired) {
                co_await queueEdgeConfig(context, peerId, {}, &demand);
            }
        }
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

        using Bridge = service::edge::persistence::EdgeNodeNetworkEntity;
        using Route = persistence::VpnRouteEntity;
        auto bridgeQueryBuilder = db.template repository<Bridge>().query_builder();
        bridgeQueryBuilder.select({ { "name", ruvia::db_expr::column(Bridge::column<"name">().name()) }, { "device", ruvia::db_expr::column(Bridge::column<"device">().name()) }, { "ipv4", ruvia::db_expr::column(Bridge::column<"ipv4">().name()) }, { "prefix_length", ruvia::db_expr::column(Bridge::column<"prefix_length">().name()) } }).and_where(ruvia::db_expr::column(Bridge::column<"node_id">().name()) == (ruvia::db_expr::value(edgeNodeId)).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(Bridge::column<"is_bridge">().name()) == ruvia::db_expr::value(true)).and_where(ruvia::db_expr::coalesce({ ruvia::db_expr::column(Bridge::column<"ipv4">().name()), ruvia::db_expr::value("") }) != ruvia::db_expr::value("")).and_where(ruvia::db_expr::column(Bridge::column<"prefix_length">().name()).between(ruvia::db_expr::value(1), ruvia::db_expr::value(30))).add_order_by(ruvia::db_expr::column(Bridge::column<"name">().name()));
        const auto bridgeRows = co_await bridgeQueryBuilder.get_raw_many();
        std::vector<BridgeRecord> bridges;
        for (const auto& row : bridgeRows) {
            const auto address = feature_detail::rowText(row, 2);
            const auto prefix = row[3].template as<std::int64_t>().value_or(0);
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
        currentQueryBuilder.select(currentColumns).and_where(ruvia::db_expr::column(Route::column<"edge_peer_id">().name()) == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid)).add_order_by(ruvia::db_expr::column(Route::column<"id">().name()));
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
                service::common::fail(21010, "没有可用的全局唯一虚拟网段", 409);
            }
            const auto targetCidr = bridge.target.text();
            const auto virtualCidr = virtualNetwork->text();
            if (existing != current.end()) {
                ruvia::db_query route;
                auto routeBuilder = db.template repository<persistence::VpnRouteEntity>().update_builder();
                routeBuilder.set(Route::column<"network_id">().set((ruvia::db_expr::value(networkId)).cast(ruvia::db_data_type::uuid))).set(Route::column<"lan_interface">().set(bridge.lanInterface)).set(Route::column<"target_cidr">().set(targetCidr)).set(Route::column<"virtual_cidr">().set(virtualCidr)).set(Route::column<"mode">().set("nat")).set(Route::column<"nat_mode">().set("masquerade")).set(Route::column<"enabled">().set(true)).set(Route::column<"status">().set("active")).set(Route::column<"last_error">().set("")).set(Route::column<"updated_at">().set_now()).and_where(ruvia::db_expr::column(Route::column<"id">().name()) == (ruvia::db_expr::value(routeId)).cast(ruvia::db_data_type::uuid));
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
                const std::array<std::string_view, 11> routeColumns{ Route::column<"id">().name(), Route::column<"network_id">().name(), Route::column<"edge_peer_id">().name(), Route::column<"lan_interface">().name(), Route::column<"target_cidr">().name(), Route::column<"virtual_cidr">().name(), Route::column<"mode">().name(), Route::column<"nat_mode">().name(), Route::column<"enabled">().name(), Route::column<"status">().name(), Route::column<"created_by">().name() };
                auto routeBuilder = db.template repository<Route>().insert_builder();
                ruvia::db_values_builder routeValues(routeColumns);
                routeValues.row({ (ruvia::db_expr::value(id)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(networkId)).cast(ruvia::db_data_type::uuid), (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(bridge.lanInterface), ruvia::db_expr::value(targetCidr), ruvia::db_expr::value(virtualCidr), ruvia::db_expr::value("nat"), ruvia::db_expr::value("masquerade"), ruvia::db_expr::value(true), ruvia::db_expr::value("active"), actorId.empty() ? ruvia::db_expr::null().cast(ruvia::db_data_type::uuid) : (ruvia::db_expr::value(actorId)).cast(ruvia::db_data_type::uuid) });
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
    VpnHubService(wireguard::HubConfig fallback, std::string instanceId, service::message::RedisChannelScope channels, bool hubEnabled = true)
        : fallback_(std::move(fallback)), instanceId_(std::move(instanceId)), channels_(channels), hubEnabled_(hubEnabled) {}

    [[nodiscard]] std::string scheduleChannel() const {
        return service::message::vpn::hubScheduleChannel(channels_, instanceId_);
    }

    ruvia::task<void> initialize(ruvia::web_worker_context& context) {
        co_await updateSchedule(context, "initialize");
    }

    ruvia::task<void> scheduleImmediate(ruvia::web_worker_context& context) {
        co_await updateSchedule(context, "trigger");
    }

    ruvia::task<std::optional<std::chrono::milliseconds>> nextDeadline(ruvia::web_worker_context& context) {
        const auto key = service::message::vpn::hubScheduleKey(instanceId_);
        const std::string_view keys[]{ key };
        const auto reply = co_await ruvia::redis(context).eval(kHubScheduleReadScript, keys, std::span<const std::string_view>{});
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
        const auto reply = co_await ruvia::redis(context).with_options({ .stop_token_ = stop }).eval(kHubScheduleClaimScript, keys, std::span<const std::string_view>{});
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

    template <typename Context>
    ruvia::task<std::string> executeOperation(Context& context, std::string_view operation, std::string_view payload, ruvia::stop_token stop = {}) {
        namespace contract = service::message::vpn;
        if (stop.stop_requested()) {
            service::common::fail(service::common::kServiceUnavailableErrorCode, "VPN background operation cancelled", 503);
        }

        if (operation == contract::kQueueEdgeConfigOperation) {
            const auto request = service::message::rpc::decodeLinePair(payload);
            if (!request || !ruvia::uuid::try_parse(request->first) || !ruvia::uuid::try_parse(request->second)) {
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
            if (!ruvia::uuid::try_parse(request.get<"peerId">().view()) ||
                !ruvia::uuid::try_parse(request.get<"networkId">().view()) ||
                !ruvia::uuid::try_parse(request.get<"edgeNodeId">().view()) ||
                !ruvia::uuid::try_parse(request.get<"actorId">().view())) {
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
            if (!ruvia::uuid::try_parse(request.get<"nodeId">().view()) ||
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
            if (!ruvia::uuid::try_parse(request.get<"peerId">().view())) {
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
    template <typename Context>
    ruvia::task<void> updateSchedule(Context& context, std::string_view action, std::optional<std::int64_t> desktop = std::nullopt) {
        const auto key = service::message::vpn::hubScheduleKey(instanceId_);
        const auto channel = scheduleChannel();
        const auto deadline = desktop ? std::to_string(*desktop) : std::string{};
        const std::string_view keys[]{ key, channel };
        const std::string_view arguments[]{ action, deadline };
        const auto reply = co_await ruvia::redis(context).eval(kHubScheduleUpdateScript, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("VPN deadline update", reply);
        }
    }

    // Activation is committed first, so the Hub must learn the reported key even
    // when a later route synchronization fails; that failure is rethrown after.
    template <typename Context>
    ruvia::task<void> activateEdge(Context& context, std::string_view nodeId, std::string_view publicKey) {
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
    // Only ownership uses the "coordination" pool; business queries use the
    // ordinary connection. Release ownership before queuing Edge configurations
    // because each queue needs its own "coordination" connection.
    template <typename Context>
    ruvia::task<wireguard::RuntimeStatus> reconcile(Context& context, ruvia::stop_token stop = {}) {
        DesktopDemand demand;
        auto status = co_await db(context, "coordination").with_options({ .stop_token_ = stop }).in_transaction([this, &context, &demand, stop](ruvia::db_transaction& ownership) -> ruvia::task<wireguard::RuntimeStatus> {
            ruvia::pg_transaction locks(ownership);
            co_await locks.advisory_lock(service::message::lock::kVpnReconciliation);
            // Persist the attempt while holding ownership: a crash or exception
            // cannot lose the retry or overwrite a newer reconciliation's schedule.
            co_await updateSchedule(context, "attempt");
            co_await locks.advisory_lock(service::message::lock::kVpnAddressAllocation);
            if (hubEnabled_) {
                if (const auto config = co_await VpnHubKeyService::loadOrInitialize(context, fallback_)) {
                    const auto handshakes = (co_await ruvia::run_blocking_joined(
                                                 context.worker(),
                                                 [hubConfig = *config]() {
                                                     return wireguard::controller().peerHandshakes(hubConfig);
                                                 },
                                                 { .stop_token_ = stop }
                                             ))
                                                .take_value();
                    if (handshakes) {
                        co_await VpnRuntimeService::updatePeerHandshakes(context, *handshakes);
                    }
                }
            }
            const auto nextReclaimMs = co_await VpnRuntimeService::reclaimUnusedPeers(context);
            demand = co_await VpnRuntimeService::desktopDemand(context);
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
                result = co_await applyHub(context, stop);
            }
            // Missing configuration has no deadline: a configuration RPC will wake
            // the hub. Only an actual failed application creates a retry deadline.
            const bool retry = hubEnabled_ && result.supported && !result.configured && result.code != "hub_config_missing";
            co_await updateSchedule(context, retry ? "failed" : "complete", nextExpiryMs);
            co_return result;
        });
        co_await VpnEdgeService::synchronizeEdgeDemand(context, demand);
        co_return status;
    }

    template <typename Context>
    ruvia::task<void> removePeer(Context& context, std::string_view publicKey) {
        // Format-only validation: a key already on the interface must stay removable.
        if (!service::common::wireguard::validKey(publicKey)) {
            service::common::fail(10002, "WireGuard Peer 公钥无效", 400);
        }
        co_await db(context, "coordination").in_transaction([this, &context, publicKey](ruvia::db_transaction& ownership) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(ownership).advisory_lock(service::message::lock::kVpnReconciliation);
            const auto config = co_await VpnHubKeyService::loadOrInitialize(context, fallback_);
            if (config) {
                const auto result = (co_await ruvia::run_blocking_joined(
                                         context.worker(),
                                         [hubConfig = *config, key = std::string(publicKey)]() {
                                             return wireguard::controller().removePeer(hubConfig, key);
                                         }
                                     ))
                                        .take_value();
                if (result.supported && !result.configured) {
                    service::common::fail(21005, "VPN Hub peer removal failed: " + result.message, 503);
                }
            }
        });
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
    template <typename Context>
    ruvia::task<wireguard::RuntimeStatus> applyHub(Context& context, ruvia::stop_token stop = {}) {
        const auto config = co_await VpnHubKeyService::loadOrInitialize(context, fallback_);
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
        const auto peers = co_await VpnRuntimeService::loadActivePeers(context);
        // Only managed keys are granted Hub access: an all-zero key can never
        // complete a handshake and would only hold an address and its routes.
        const auto grantable = [](const VpnRuntimeService::Peer& peer) {
            return service::common::wireguard::validManagedKey(peer.publicKey) && service::utils::network::parseIpv4(peer.assignedIpv4);
        };
        std::unordered_set<std::string> expected;
        std::vector<firewall::ClientAccess> clients;
        std::vector<wireguard::Peer> configured;
        std::vector<std::string> expectedRoutes;
        for (const auto& record : peers) {
            if (!grantable(record)) {
                continue;
            }
            expected.insert(record.publicKey);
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
            co_await VpnRuntimeService::updatePeerHandshakes(context, *outcome.handshakes);
        }
        co_return outcome.status;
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
    const service::message::RedisChannelScope channels_;
    const bool hubEnabled_{ true };
};

} // namespace service::vpn
