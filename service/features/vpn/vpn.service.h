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
#include <ruvia/db_pg_query.h>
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
        static const ruvia::redis_script script{ kDesktopSessionDeadlineScript };
        const auto replies = co_await service::utils::redis::evalShaPipeline(
            redis(context),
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

    template <typename Context, typename Database>
    static ruvia::task<DesktopDemand> desktopDemand(Context& context, Database& database) {
        using Access = persistence::VpnEffectiveEdgeAccessEntity;
        using Peer = persistence::VpnPeerEntity;
        auto selectionsBuilder = database.template repository<persistence::VpnEffectiveEdgeAccessEntity>().query_builder("access");
        selectionsBuilder.select({ { "edge_peer_id", (Access::column<"edge_peer_id">("access").to_expr()).cast(ruvia::db_data_type::text) }, { "peer_id", (Access::column<"peer_id">("access").to_expr()).cast(ruvia::db_data_type::text) } }).template join<persistence::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", Peer::column<"id">("peer") == Access::column<"peer_id">("access")).and_where(Peer::column<"client_managed">("peer").is_true()).and_where(Peer::column<"peer_type">("peer") == "windows");
        const auto rows = co_await selectionsBuilder.get_many();
        std::vector<std::string> uniqueClientIds;
        std::unordered_set<std::string_view> seenClientIds;
        for (const auto& row : rows) {
            const auto& clientPeerId = row.template get<"peer_id">();
            if (seenClientIds.insert(clientPeerId).second) {
                uniqueClientIds.push_back(clientPeerId);
            }
        }
        const auto snapshots = co_await querySessionDeadlines(context, uniqueClientIds);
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
            if (!row.template is_null<"edge_peer_id">() && activeClients.contains(row.template get<"peer_id">())) {
                demand.edgePeers.insert(row.template get<"edge_peer_id">());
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
        using Peer = persistence::VpnPeerEntity;
        const auto edgeRevokedIdleMs = (ruvia::db_expr::call(
                                            "floor",
                                            { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::now() - ruvia::db_expr::column(Peer::column<"updated_at">().name()))) * 1000 }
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
                                        { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (ruvia::db_expr::now() - ruvia::db_expr::column(Peer::column<"updated_at">().name()))) * 1000 }
                                    ))
                                       .cast(ruvia::db_data_type::big_int);
        const auto handshakeIdleMs = (ruvia::db_expr::call(
                                          "floor",
                                          { ruvia::pg_expr::extract(
                                                ruvia::pg_date_part::epoch,
                                                ruvia::db_expr::now() - ruvia::db_expr::coalesce({ ruvia::db_expr::column(Peer::column<"last_handshake_at">().name()), ruvia::db_expr::column(Peer::column<"updated_at">().name()) })
                                            ) *
                                            1000 }
                                      ))
                                         .cast(ruvia::db_data_type::big_int);
        auto peersBuilder = db(context).template repository<persistence::VpnPeerEntity>().query_builder();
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
        const auto snapshots = co_await querySessionDeadlines(context, peerIds);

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
            auto revokeBuilder = db(context).template repository<persistence::VpnPeerEntity>().update_builder();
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
            { Route::column<"virtual_cidr">("r").to_expr() }
        };
        routes
            .select(ruvia::pg_expr::ordered_aggregate("string_agg", { Route::column<"virtual_cidr">("r").to_expr(), ruvia::db_expr::value(", ") }, routeOrder))
            .from(persistence::VpnRouteEntity::table_name(), "r")
            .and_where(Route::column<"edge_peer_id">("r") == PeerRow::column<"id">("p"))
            .and_where(Route::column<"enabled">("r").is_true())
            .and_where(Route::column<"status">("r") == "active");
        ruvia::db_query allowed;
        const std::vector<ruvia::db_order_term> allowedOrder{
            { RouteAccess::column<"virtual_cidr">("access").to_expr() }
        };
        allowed
            .select(ruvia::pg_expr::ordered_aggregate("string_agg", { RouteAccess::column<"virtual_cidr">("access").to_expr(), ruvia::db_expr::value(", ") }, allowedOrder))
            .from(persistence::VpnEffectiveRouteAccessEntity::table_name(), "access")
            .and_where(RouteAccess::column<"peer_id">("access") == PeerRow::column<"id">("p"));
        ruvia::db_query addresses;
        const std::vector<ruvia::db_order_term> addressOrder{
            { EdgeAccess::column<"edge_address">("access").to_expr() }
        };
        addresses
            .select(ruvia::pg_expr::ordered_aggregate("string_agg", { EdgeAccess::column<"edge_address">("access").to_expr(), ruvia::db_expr::value(", ") }, addressOrder))
            .from(persistence::VpnEffectiveEdgeAccessEntity::table_name(), "access")
            .and_where(EdgeAccess::column<"peer_id">("access") == PeerRow::column<"id">("p"));
        auto peersQueryBuilder = db(context).template repository<persistence::VpnPeerEntity>().query_builder("p");
        peersQueryBuilder.select({ PeerRow::column<"public_key">("p").select(), { "assigned_ipv4", ruvia::db_expr::call("host", { PeerRow::column<"assigned_ipv4">("p").to_expr() }) }, PeerRow::column<"peer_type">("p").select(), { "source_routes", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(routes), ruvia::db_expr::value("") }) }, { "allowed_routes", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(allowed), ruvia::db_expr::value("") }) }, { "edge_addresses", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(addresses), ruvia::db_expr::value("") }) } }).template join<persistence::VpnNetworkEntity>(ruvia::db_join_type::inner, "n", Network::column<"id">("n") == PeerRow::column<"network_id">("p")).and_where(PeerRow::column<"status">("p") == "active").and_where(Network::column<"status">("n") == "enabled").and_where(Network::column<"deleted_at">("n").is_null()).and_where(PeerRow::column<"public_key">("p").to_expr() != ruvia::db_expr::value("")).and_where(PeerRow::column<"client_managed">("p").is_false() || ruvia::db_expr::call("vpn_desktop_user_authorized", { PeerRow::column<"user_id">("p").to_expr() }).is_true()).add_order_by(PeerRow::column<"id">("p").to_expr());
        auto rows = co_await peersQueryBuilder.template get_many<persistence::ActiveHubPeer>();
        std::vector<Peer> peers;
        peers.reserve(rows.size());
        for (auto& row : rows) {
            peers.push_back(Peer{
                std::move(row).template take<"public_key">(),
                std::move(row).template take<"assigned_ipv4">(),
                std::move(row).template take<"peer_type">(),
                std::move(row).template take<"source_routes">(),
                std::move(row).template take<"allowed_routes">(),
                std::move(row).template take<"edge_addresses">(),
            });
        }
        co_return peers;
    }

    template <typename Context>
    static ruvia::task<void> updatePeerHandshakes(
        Context& context,
        const std::unordered_map<std::string, std::uint64_t>& handshakes
    ) {
        using PeerRow = persistence::VpnPeerEntity;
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
        auto handshakeBuilder = db(context).template repository<persistence::VpnPeerEntity>().update_builder();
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
            networkBuilder.select({ Network::column<"hub_private_key">().select(), Network::column<"hub_public_key">().select(), Network::column<"hub_endpoint">().select(), Network::column<"hub_listen_port">().select() }).and_where(ruvia::db_expr::column(Network::column<"id">().name()) == (ruvia::db_expr::value(service::message::vpn::kDefaultNetworkId)).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(Network::column<"name">().name()) == ruvia::db_expr::value(service::message::vpn::kDefaultNetworkName)).and_where(ruvia::db_expr::column(Network::column<"status">().name()) == ruvia::db_expr::value("enabled")).and_where(ruvia::db_expr::column(Network::column<"deleted_at">().name()).is_null()).limit(1).lock({ .mode_ = ruvia::db_row_lock::update });
            const auto network = co_await networkBuilder.get_first();
            if (!network) {
                if (!service::common::wireguard::validManagedKey(fallback.privateKey)) {
                    co_return std::nullopt;
                }
                co_return fallback;
            }

            auto config = fallback;
            const auto& storedPrivateKey = network->template get<"hub_private_key">();
            const auto& storedPublicKey = network->template get<"hub_public_key">();
            const auto& storedEndpoint = network->template get<"hub_endpoint">();
            const auto storedPort = network->template get<"hub_listen_port">();
            if (!storedEndpoint.empty()) {
                config.endpoint = storedEndpoint;
            }
            if (storedPort > 0 && storedPort <= 65535) {
                config.listenPort = static_cast<std::uint16_t>(storedPort);
            }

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
            if (storedPort != config.listenPort) {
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
        const bool changed = co_await db(context, "coordination").in_transaction([&context, peerId, networkId, edgeNodeId, actorId](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnAddressAllocation);
            co_return co_await syncEdgeBridgeRoutes(transaction, peerId, networkId, edgeNodeId, actorId, context.template worker_state<service::common::UuidV7State>(), SyncOrigin::Manual);
        });
        if (changed) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
    }

    // Commit the key and the usable routes together. In particular a pending
    // peer must not briefly grant access to an old LAN when it becomes active.
    template <typename Context>
    static ruvia::task<std::vector<std::string>> activateEdgePeers(Context& context, std::string_view nodeId, std::string_view publicKey, std::string_view sessionEpoch) {
        using PeerRow = persistence::VpnPeerEntity;
        using Network = persistence::VpnNetworkEntity;
        using Node = service::edge::persistence::EdgeNodeEntity;
        bool changed = false;
        auto peers = co_await db(context, "coordination").in_transaction([&context, &changed, nodeId, publicKey, sessionEpoch](ruvia::db_transaction& transaction) -> ruvia::task<std::vector<std::string>> {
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
                .and_where(PeerRow::column<"status">("p") != "revoked")
                .and_where(Node::column<"enrollment_status">("e") == "approved")
                .and_where(ruvia::pg_expr::json_text_equals(capability, "reportEpoch", sessionEpoch))
                .and_where(ruvia::pg_expr::json_path_text(capability, { "vpn", "supportsVpn" }) == "true")
                .and_where(ruvia::pg_expr::json_path_text(capability, { "vpn", "publicKey" }) == ruvia::db_expr::value(publicKey))
                .lock({ .mode_ = ruvia::db_row_lock::update });
            auto rows = co_await eligible.template get_many<persistence::ActivatedEdgePeer>();
            std::vector<std::string> ids;
            ids.reserve(rows.size());
            for (auto& row : rows) {
                const auto& id = row.template get<"id">();
                if (row.template get<"public_key">() != publicKey || row.template get<"status">() != "active") {
                    auto activate = transaction.template repository<PeerRow>().update_builder();
                    activate.set(PeerRow::column<"public_key">().set(publicKey))
                        .set(PeerRow::column<"status">().set("active"))
                        .set(PeerRow::column<"updated_at">().set_now())
                        .where(PeerRow::column<"id">() == id);
                    (void)co_await activate.execute();
                    changed = true;
                }
                const auto owner = row.template is_null<"created_by">() ? std::string_view{} : std::string_view(row.template get<"created_by">());
                changed |= co_await syncEdgeBridgeRoutes(transaction, id, row.template get<"network_id">(), nodeId, owner, context.template worker_state<service::common::UuidV7State>(), SyncOrigin::Capability);
                // Dispatch or Hub application can still be outstanding after a commit.
                ids.push_back(std::move(row).template take<"id">());
            }
            co_return ids;
        });
        if (changed) {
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
        const auto status = applied ? "active" : "error";
        const auto lastError = applied ? std::string_view{} : result.get<"errorMessage">().view();
        // The LAN can disappear before the replacement revision is queued.
        // Even a current ACK applies only to routes eligible for that request.
        auto updateBuilder = db(context).template repository<persistence::VpnRouteEntity>().update_builder("route");
        updateBuilder.set(Route::column<"status">().set(status))
            .set(Route::column<"last_error">().set(lastError))
            .set(Route::column<"updated_at">().set_now())
            .where(Route::column<"edge_peer_id">("route") == peerId)
            .and_where(Route::column<"enabled">("route").is_true())
            .and_where(Route::column<"status">("route") != "disabled")
            .and_where((Route::column<"status">("route") != status) || (Route::column<"last_error">("route") != lastError))
            .and_where(ruvia::db_expr::subquery(revision) == ruvia::db_expr::value(result.get<"configVersion">()).cast(ruvia::db_data_type::big_int));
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
        std::string_view sessionEpoch = {}
    ) {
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
            bool created;
        };

        const auto demand = co_await VpnRuntimeService::desktopDemand(c);
        const bool demanded = demand.edgePeers.contains(std::string(peerId));
        const auto dispatch = co_await db(c, "coordination").in_transaction([&c, peerId, actorId, sessionEpoch, demanded](ruvia::db_transaction& configuration) -> ruvia::task<std::optional<Dispatch>> {
            co_await ruvia::pg_transaction(configuration).advisory_lock(peerId, service::message::lock::kVpnEdgeConfigSeed);
            const auto capability = ruvia::db_expr::call(
                "lower",
                { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_path_text(Node::column<"capability">("e").to_expr(), { "vpn", "supportsVpn" }), ruvia::db_expr::value("") }) }
            );
            auto peerBuilder = configuration.template repository<persistence::VpnPeerEntity>().query_builder("p");
            peerBuilder.select({ PeerRow::column<"edge_node_id">("p").select(), { "assigned_ipv4", ruvia::db_expr::call("host", { PeerRow::column<"assigned_ipv4">("p").to_expr() }) }, PeerRow::column<"config_revision">("p").select(), PeerRow::column<"status">("p").select(), Network::column<"hub_public_key">("n").select(), Network::column<"hub_endpoint">("n").select(), Network::column<"hub_listen_port">("n").select(), { "created_by", (ruvia::db_expr::coalesce({ Network::column<"created_by">("n").to_expr(), Node::column<"approved_by">("e").to_expr() })).cast(ruvia::db_data_type::text) }, Network::column<"status">("n").as("network_status") }).template join<Network>(ruvia::db_join_type::inner, "n", Network::column<"id">("n") == PeerRow::column<"network_id">("p")).template join<Node>(ruvia::db_join_type::inner, "e", Node::column<"id">("e") == PeerRow::column<"edge_node_id">("p")).and_where(PeerRow::column<"id">("p").to_expr() == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid)).and_where(PeerRow::column<"peer_type">("p") == "edge").and_where(Node::column<"enrollment_status">("e") == "approved").and_where(ruvia::db_expr::binary(capability, ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("true"), ruvia::db_expr::value("t"), ruvia::db_expr::value("1") })).is_true());
            peerBuilder.add_select({ PeerRow::column<"public_key">("p").select() });
            if (!sessionEpoch.empty()) {
                const auto report = Node::column<"capability">("e").to_expr();
                peerBuilder.and_where(ruvia::pg_expr::json_text_equals(report, "reportEpoch", sessionEpoch))
                    .and_where(ruvia::pg_expr::json_path_text(report, { "vpn", "publicKey" }) == PeerRow::column<"public_key">("p").to_expr())
                    .and_where(PeerRow::column<"status">("p") == "active");
            }
            auto peer = co_await peerBuilder.template get_first<persistence::EdgePeerConfig>();
            if (!peer) {
                co_return std::nullopt;
            }

            auto nodeId = std::move(*peer).template take<"edge_node_id">();
            auto& uuidState = c.template worker_state<service::common::UuidV7State>();
            auto envelope = service::edge::protocol::outbound(service::utils::nextUuid(uuidState), service::message::utcNowMilliseconds(), c.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
            auto* request = envelope.mutable_vpn_config_request();
            request->set_enabled(demanded && peer->template get<"status">() != "revoked" && peer->template get<"network_status">() == "enabled");
            request->set_hub_public_key(std::move(*peer).template take<"hub_public_key">());
            request->set_hub_endpoint(std::move(*peer).template take<"hub_endpoint">());
            request->set_hub_listen_port(static_cast<std::uint32_t>(peer->template get<"hub_listen_port">()));
            request->set_edge_address(std::move(*peer).template take<"assigned_ipv4">() + "/32");
            if (request->enabled()) {
                auto routesBuilder = configuration.template repository<Route>().query_builder();
                // An apply error may be retried; a suspended LAN must not be sent.
                routesBuilder.select({ { "id", Route::column<"id">().to_expr().cast(ruvia::db_data_type::text) }, Route::column<"virtual_cidr">().select(), Route::column<"target_cidr">().select(), Route::column<"mode">().select(), Route::column<"nat_mode">().select() })
                    .where(Route::column<"edge_peer_id">() == peerId)
                    .and_where(Route::column<"enabled">().is_true())
                    .and_where(Route::column<"status">() != "disabled")
                    .add_order_by(Route::column<"virtual_cidr">().to_expr())
                    .add_order_by(Route::column<"id">().to_expr())
                    .limit(16);
                auto routeRows = co_await routesBuilder.get_many();
                for (auto& row : routeRows) {
                    auto* route = request->add_routes();
                    route->set_route_id(std::move(row).template take<"id">());
                    route->set_virtual_cidr(std::move(row).template take<"virtual_cidr">());
                    route->set_target_cidr(std::move(row).template take<"target_cidr">());
                    route->set_mode(std::move(row).template take<"mode">());
                    route->set_nat_mode(std::move(row).template take<"nat_mode">());
                    route->set_enabled(true);
                }
            }
            // Hash only the desired state. A rotated Edge key changes the tunnel
            // even though that key isn't part of the outbound protobuf.
            auto material = request->SerializeAsString();
            material.append(peer->template get<"public_key">());
            const auto configHash = service::utils::sha256Hex(material);
            const auto revision = peer->template get<"config_revision">();
            std::string requestId;
            if (actorId.empty() && revision > 0) {
                const auto version = std::to_string(revision);
                const auto body = Task::column<"request">().to_expr();
                const auto status = Task::column<"status">();
                const auto recent = Task::column<"updated_at">().to_expr() > ruvia::pg_expr::clock_timestamp() - ruvia::pg_expr::interval("60 seconds");
                auto matching = configuration.template repository<Task>().query_builder();
                matching.select({ Task::column<"id">().select(), status.select() })
                    .where(Task::column<"node_id">() == nodeId)
                    .and_where(Task::column<"task_type">() == "vpn")
                    .and_where(ruvia::pg_expr::json_text_equals(body, "peerId", peerId))
                    .and_where(ruvia::pg_expr::json_text_equals(body, "configVersion", version))
                    .and_where(ruvia::pg_expr::json_text_equals(body, "configHash", configHash));
                auto delivered = (status == "succeeded") || ((status == "running") && recent);
                if (!sessionEpoch.empty()) {
                    delivered = delivered && ruvia::pg_expr::json_text_equals(body, "sessionEpoch", sessionEpoch);
                }
                matching.and_where((status == "pending") || delivered);
                if (auto previous = co_await matching.get_first()) {
                    if (previous->template get<"status">() != "pending") {
                        co_return std::nullopt;
                    }
                    // The transaction may have committed before Redis accepted
                    // the request. The gateway claims a pending ID only once.
                    requestId = std::move(*previous).template take<"id">();
                }
            }
            const bool created = requestId.empty();
            if (created) {
                requestId = service::utils::nextUuid(uuidState);
            }
            std::uint8_t requestBytes[16]{};
            if (!service::common::uuidBytes(requestId, requestBytes)) {
                co_return std::nullopt;
            }
            request->set_request_id(service::edge::protocol::bytes(requestBytes, sizeof(requestBytes)));
            const auto nextVersion = created ? revision + 1 : revision;
            request->set_config_version(static_cast<std::uint64_t>(nextVersion));
            auto wire = service::edge::protocol::encode(envelope);
            if (wire.empty()) {
                co_return std::nullopt;
            }
            if (!created) {
                co_return Dispatch{ .nodeId = std::move(nodeId), .wire = std::move(wire), .created = false };
            }
            const auto createdBy = actorId.empty() && !peer->template is_null<"created_by">() ? std::string_view(peer->template get<"created_by">()) : actorId;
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
                .and_where(Task::column<"status">().not_in({ "succeeded", "failed" }))
                .and_where(ruvia::pg_expr::json_text_equals(ruvia::db_expr::column(Task::column_name<"request">()), "peerId", peerId));
            auto taskBuilder = configuration.template repository<Task>().insert_builder();
            const std::array<std::string_view, 5> taskColumns{ Task::column<"id">().name(), Task::column<"node_id">().name(), Task::column<"task_type">().name(), Task::column<"request">().name(), Task::column<"created_by">().name() };
            ruvia::db_values_builder taskValues(taskColumns);
            taskBuilder.with("superseded", superseded);
            const auto text = [](std::string_view value) {
                return ruvia::db_expr::value(value).cast(ruvia::db_data_type::text);
            };
            const auto taskRequest = ruvia::pg_expr::jsonb_build_object({
                text("peerId"),
                text(peerId),
                text("configVersion"),
                ruvia::db_expr::value(nextVersion).cast(ruvia::db_data_type::big_int),
                text("enabled"),
                ruvia::db_expr::value(request->enabled()).cast(ruvia::db_data_type::boolean),
                text("configHash"),
                text(configHash),
            });
            taskValues.row({ ruvia::db_expr::value(requestId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(nodeId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value("vpn"), taskRequest, ruvia::db_expr::value(createdBy).cast(ruvia::db_data_type::uuid) });
            taskBuilder.insert_from(taskColumns, taskValues.query());
            (void)co_await taskBuilder.execute();
            auto revisionBuilder = configuration.template repository<persistence::VpnPeerEntity>().update_builder();
            revisionBuilder.set(PeerRow::column<"config_revision">().set(nextVersion)).set(PeerRow::column<"updated_at">().set_now()).and_where(ruvia::db_expr::column(PeerRow::column<"id">().name()) == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid));
            (void)co_await revisionBuilder.execute();
            co_return Dispatch{ .nodeId = std::move(nodeId), .wire = std::move(wire), .created = true };
        });
        if (dispatch) {
            if (dispatch->created) {
                co_await service::live::notifyOutboxIfWorker(c);
            }
            co_await service::edge::dispatch::enqueue(redis(c), c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, dispatch->nodeId, service::message::edge::vpnQueueKey(dispatch->nodeId), dispatch->wire);
        }
    }

    // Queue a configuration for every edge peer whose last requested enabled
    // state differs from the given desktop demand. An unchanged demand sends
    // nothing, so repeated calls are idempotent. The caller must not hold a
    // "coordination" connection: each queued configuration acquires one.
    template <typename Context>
    static ruvia::task<void> synchronizeEdgeDemand(Context& context, const DesktopDemand& demand) {
        using PeerRow = persistence::VpnPeerEntity;
        using Task = service::edge::persistence::EdgeTaskEntity;
        ruvia::db_query latest;
        latest
            .select(ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "enabled"))
            .from(Task::table_name(), "task")
            .and_where(Task::column<"task_type">("task") == "vpn")
            .and_where(ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "peerId") == (PeerRow::column<"id">("peer").to_expr()).cast(ruvia::db_data_type::text))
            .and_where(Task::column<"node_id">("task") == PeerRow::column<"edge_node_id">("peer"))
            .and_where(ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "configVersion") == PeerRow::column<"config_revision">("peer").to_expr().cast(ruvia::db_data_type::text))
            .limit(1);
        auto peersBuilder = db(context).template repository<persistence::VpnPeerEntity>().query_builder("peer");
        peersBuilder.select({ { "id", (PeerRow::column<"id">("peer").to_expr()).cast(ruvia::db_data_type::text) } }).add_select({ { "previous_enabled", ruvia::db_expr::subquery(latest) } }).and_where(PeerRow::column<"peer_type">("peer") == "edge");
        const auto rows = co_await peersBuilder.template get_many<persistence::EdgePeerDemand>();
        for (const auto& row : rows) {
            const auto& peerId = row.template get<"id">();
            const auto desired = demand.edgePeers.contains(peerId) ? "true" : "false";
            if (row.template is_null<"previous_enabled">() || row.template get<"previous_enabled">() != desired) {
                co_await queueEdgeConfig(context, peerId);
            }
        }
    }

  private:
    enum class SyncOrigin : std::uint8_t {
        Manual,
        Capability,
    };

    struct BridgeRecord final {
        std::string_view lanInterface;
        std::optional<service::utils::network::Ipv4Cidr> target;
        std::string_view reason;
        const persistence::VpnRouteEntity* existing{};
    };

    static BridgeRecord bridgeRecord(const service::edge::persistence::EdgeNodeNetworkEntity& row) {
        const std::string_view name = row.get<"device">().empty() ? row.get<"name">() : row.get<"device">();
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
        const persistence::VpnRouteEntity* existing;
        std::optional<service::utils::network::Ipv4Cidr> target;
        std::optional<service::utils::network::Ipv4Cidr> virtualNetwork;
    };

    struct Mapping final {
        std::optional<service::utils::network::Ipv4Cidr> virtualNetwork;
        int errorCode{};
        std::string_view reason{};
    };

    static Mapping planMapping(const BridgeRecord& bridge, const std::vector<BridgeRecord>& bridges, const std::vector<Allocation>& allocations) {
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
    static ruvia::task<bool> syncEdgeBridgeRoutes(ruvia::db_transaction& db, std::string_view peerId, std::string_view networkId, std::string_view edgeNodeId, std::string_view actorId, service::common::UuidV7State& uuidState, SyncOrigin origin) {
        using Bridge = service::edge::persistence::EdgeNodeNetworkEntity;
        using Route = persistence::VpnRouteEntity;
        auto bridgeQuery = db.template repository<Bridge>().query_builder();
        bridgeQuery.select({ Bridge::column<"name">().select(), Bridge::column<"device">().select(), Bridge::column<"address_mode">().select(), Bridge::column<"is_up">().select(), Bridge::column<"ipv4">().select(), Bridge::column<"prefix_length">().select() })
            .where(Bridge::column<"node_id">() == edgeNodeId)
            .and_where(Bridge::column<"is_bridge">().is_true())
            .add_order_by(Bridge::column<"name">().to_expr());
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
            service::common::fail(21008, "EdgeNode 尚未上报可映射的私有桥接 LAN 网段", 409);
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
                    service::common::fail(mapping.errorCode, mapping.reason, 409);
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
                    changed |= (co_await suspend.execute()).affected_rows() > 0;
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
                changed |= (co_await update.execute()).affected_rows() > 0;
                for (auto& route : allocations) {
                    if (route.existing == existing) {
                        route.target = bridge.target;
                        route.virtualNetwork = mapping.virtualNetwork;
                        break;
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
                changed = true;
                allocations.push_back({ nullptr, bridge.target, mapping.virtualNetwork });
            }
        }
        co_return changed;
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
        return updateSchedule(context, "initialize");
    }

    ruvia::task<void> scheduleImmediate(ruvia::web_worker_context& context) {
        return updateSchedule(context, "trigger");
    }

    ruvia::task<std::optional<std::chrono::milliseconds>> nextDeadline(ruvia::web_worker_context& context) {
        const auto key = service::message::vpn::hubScheduleKey(instanceId_);
        const std::string_view keys[]{ key };
        static const ruvia::redis_script script{ kHubScheduleReadScript };
        const auto reply = co_await ruvia::redis(context).eval_script(script, keys);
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
        static const ruvia::redis_script script{ kHubScheduleClaimScript };
        const auto reply = co_await ruvia::redis(context).with_options({ .stop_token_ = stop }).eval_script(script, keys);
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
                co_await activateEdge(context, nodeId, request.get<"publicKey">().view(), request.get<"sessionEpoch">().view());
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
        static const ruvia::redis_script script{ kHubScheduleUpdateScript };
        const auto reply = co_await ruvia::redis(context).eval_script(script, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::utils::redis::throwValue("VPN deadline update", reply);
        }
    }

    // Even on a dispatch failure the Hub must withdraw suspended routes.
    template <typename Context>
    ruvia::task<void> activateEdge(Context& context, std::string_view nodeId, std::string_view publicKey, std::string_view sessionEpoch) {
        const auto lease = co_await redis(context).get(service::message::edge::sessionKey(nodeId));
        const auto session = lease ? service::edge::session_state::parse(*lease) : std::nullopt;
        if (!session || std::to_string(session->epoch) != sessionEpoch) {
            co_return;
        }
        const auto peers = co_await VpnEdgeService::activateEdgePeers(context, nodeId, publicKey, sessionEpoch);
        std::exception_ptr failure;
        try {
            for (const auto& peerId : peers) {
                co_await VpnEdgeService::queueEdgeConfig(context, peerId, {}, sessionEpoch);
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
