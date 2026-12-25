#include "service/modules/vpn/network/network.service.h"

#include <array>
#include <unordered_set>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/entities/vpn.entity.h"
#include "service/infra/database/commit.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/vpn/control.internal.h"
#include "service/modules/vpn/network/network.internal.h"
#include "service/modules/vpn/query.internal.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.error.h"

namespace service::vpn {

namespace {
constexpr std::string_view kDefaultOverlayCidr{ "100.96.0.0/16" };
} // namespace

ruvia::task<service::common::Result<std::string>> ensureDefaultNetwork(service::middleware::RequestContext& c) {
    using Network = service::entities::VpnNetworkEntity;
    auto fastQuery = db(c).repository<Network>().query_builder();
    fastQuery
        .select({ { "id", ruvia::db_expr::column(Network::column_name<"id">()).cast(ruvia::db_data_type::text) }, Network::column<"overlay_cidr">().select(), Network::column<"status">().select() })
        .where(ruvia::db_expr::column(Network::column_name<"name">()) == service::message::vpn::kDefaultNetworkName)
        .and_where(ruvia::db_expr::column(Network::column_name<"deleted_at">()).is_null());
    auto current = co_await fastQuery.get_first();
    if (current && current->get<"overlay_cidr">() == kDefaultOverlayCidr && current->get<"status">() == "enabled") {
        co_return std::move(*current).take<"id">();
    }

    const auto& hubDefaults = c.worker_state<service::message::vpn::VpnHubDefaults>();
    const auto& hubPublicKey = hubDefaults.publicKey;
    const auto& hubEndpoint = hubDefaults.endpoint;
    const auto hubListenPort = hubDefaults.listenPort;
    bool created = false;
    bool updated = false;
    const auto provision = [&c, &hubPublicKey, &hubEndpoint, hubListenPort, &created, &updated](ruvia::db_transaction& transaction) -> ruvia::task<service::common::Result<std::string>> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnDefaultNetwork);
        auto existingQueryBuilder = transaction.repository<Network>().query_builder();
        existingQueryBuilder
            .select({ { "id", ruvia::db_expr::column(Network::column_name<"id">()).cast(ruvia::db_data_type::text) }, Network::column<"overlay_cidr">().select(), Network::column<"status">().select() })
            .where(ruvia::db_expr::column(Network::column_name<"name">()) == service::message::vpn::kDefaultNetworkName)
            .and_where(ruvia::db_expr::column(Network::column_name<"deleted_at">()).is_null());
        auto existing = co_await existingQueryBuilder.get_first();
        std::string networkId;
        if (existing) {
            networkId = std::move(*existing).take<"id">();
            updated = existing->get<"overlay_cidr">() != kDefaultOverlayCidr || existing->get<"status">() != "enabled";
        } else {
            const std::array<std::string_view, 7> insertColumns{ Network::column_name<"id">(), Network::column_name<"name">(), Network::column_name<"overlay_cidr">(), Network::column_name<"hub_public_key">(), Network::column_name<"hub_endpoint">(), Network::column_name<"hub_listen_port">(), Network::column_name<"created_by">() };
            auto insertBuilder = transaction.repository<Network>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ ruvia::db_expr::value(service::message::vpn::kDefaultNetworkId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(service::message::vpn::kDefaultNetworkName), ruvia::db_expr::value(kDefaultOverlayCidr), ruvia::db_expr::value(hubPublicKey), ruvia::db_expr::value(hubEndpoint), ruvia::db_expr::value(static_cast<int>(hubListenPort)), ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid) });

            const std::array<ruvia::borrowed_text, 1> conflictColumns1{ { Network::column_name<"id">() } };
            const std::array<ruvia::db_assignment, 4> conflictUpdates3{ { Network::column<"name">().set_excluded(), Network::column<"overlay_cidr">().set_excluded(), Network::column<"deleted_at">().set_null(), Network::column<"updated_at">().set_now() } };
            insertBuilder.insert_from(insertColumns, insertValues.query())
                .on_conflict(ruvia::db_do_update{ .target_ = ruvia::db_conflict_columns(conflictColumns1), .update_ = { .update_set_ = conflictUpdates3 } })
                .returning({ { "id", ruvia::db_expr::column(Network::column_name<"id">()).cast(ruvia::db_data_type::text) } });
            auto inserted = co_await insertBuilder.get_scalar<std::string>();
            if (!inserted) {
                co_return service::common::err(kConfigCorruptedErrorCode, "默认 iot-server VPN 网络创建失败", 500);
            }
            networkId = std::move(*inserted);
            created = true;
            if (!c.userId.empty()) {
                co_await service::auth::ResourceAcl::grantCreatorManage(
                    transaction,
                    c.worker_state<service::common::UuidV7State>(),
                    c.userId,
                    "vpn_network",
                    networkId
                );
            }
        }
        if (updated) {
            auto updateBuilder = transaction.repository<Network>().update_builder();
            updateBuilder.set(Network::column<"name">().set(service::message::vpn::kDefaultNetworkName)).set(Network::column<"overlay_cidr">().set(kDefaultOverlayCidr)).set(Network::column<"status">().set("enabled")).set(Network::column<"deleted_at">().set_null()).set(Network::column<"updated_at">().set_now()).where(ruvia::db_expr::column(Network::column_name<"id">()) == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid));
            (void)co_await updateBuilder.execute();
        }
        co_return networkId;
    };
    co_return co_await infra::database::commitAndNotify(infra::database::onLock(c, message::lock::kVpnDefaultNetwork), provision, [&](const std::string& id) {
        if (created && !c.userId.empty()) {
            common::changed(c, message::live::topic::kAuth);
        }
        if (created || updated) {
            common::changed(c, message::vpn::kHubReleaseTopic);
            common::changed(c, message::live::topic::kVpn, id);
        }
    });
}

// An enrollment may be the first request after a crash or an overdue timer.
// Only the Hub can release a reservation; the allocator never revokes or
// deletes a Peer on the strength of an out-of-transaction Redis observation.
ruvia::task<service::common::Result<void>> reclaimBeforeAllocation(service::middleware::RequestContext& c, std::string_view networkId) {
    using Peer = service::entities::VpnPeerEntity;
    const auto cutoff = [](std::int64_t milliseconds) {
        const std::array<ruvia::pg_named_argument, 1> args{ { { "secs", ruvia::db_expr::value(milliseconds / 1000) } } };
        return ruvia::db_expr::now() - ruvia::pg_expr::call("make_interval", {}, args);
    };
    const auto idle = Peer::column<"updated_at">().to_expr() <= cutoff(service::message::vpn::kDesktopSessionLeaseMs);
    const auto staleClient = (Peer::column<"peer_type">() == "windows") && Peer::column<"client_managed">().is_true() &&
        (Peer::column<"status">() != "revoked") && (Peer::column<"last_handshake_at">().is_null() || Peer::column<"last_handshake_at">().to_expr() <= cutoff(service::message::vpn::kDesktopHandshakeGraceMs));
    const auto staleEdge = (Peer::column<"peer_type">() == "edge") && (Peer::column<"status">() == "revoked") && Peer::column<"revoked_at">().is_null() &&
        Peer::column<"release_id">().is_null() && (Peer::column<"updated_at">().to_expr() <= cutoff(message::vpn::kEdgeReservationMs));
    auto candidates = db(c).repository<Peer>().query_builder();
    candidates.where(Peer::column<"network_id">() == networkId)
        .and_where(Peer::column<"release_id">().is_not_null() || (idle && staleClient) || staleEdge);
    if (co_await candidates.get_exists()) {
        co_return co_await reconcileHub(c);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<std::uint32_t>> allocateAddressFromDb(
    ruvia::db_transaction& db,
    std::string_view networkId,
    const service::utils::network::Ipv4Cidr& overlay
) {
    using Peer = service::entities::VpnPeerEntity;
    const auto reserved = (Peer::column<"peer_type">() != "windows") ||
        (Peer::column<"status">() != "revoked") || Peer::column<"release_id">().is_not_null();
    auto queryBuilder = db.repository<Peer>().query_builder();
    queryBuilder.select({ { "assigned_ipv4", ruvia::db_expr::call("host", { Peer::column<"assigned_ipv4">().to_expr() }) } })
        .where(Peer::column<"network_id">() == networkId)
        .and_where(reserved);
    std::unordered_set<std::uint32_t> used;
    for (const auto& address : co_await queryBuilder.get_scalars<std::string>()) {
        if (const auto value = service::utils::network::parseIpv4(address)) {
            used.emplace(*value);
        }
    }
    for (std::uint32_t offset = 2; offset + 1 < overlay.size(); ++offset) {
        const auto candidate = *service::utils::network::hostAddress(overlay, offset);
        if (!used.contains(candidate)) {
            co_return candidate;
        }
    }
    co_return service::common::err(kLeaseConflictErrorCode, "VPN Overlay 地址池已耗尽", 409);
}

ruvia::task<service::common::Result<common::JsonPage>> VpnNetworkService::list(
    service::middleware::RequestContext& c,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> keyword,
    std::optional<std::string_view> status
) {
    const auto paging = service::common::tryNormalizePage(page, pageSize);
    if (!paging) {
        co_return service::common::err(kInvalidRequestErrorCode, paging.error().message, paging.error().status);
    }
    const auto defaultNetworkId = co_await ensureDefaultNetwork(c);
    if (!defaultNetworkId) {
        co_return service::common::err(defaultNetworkId.error());
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    auto listQueryBuilder = db(c).repository<service::entities::VpnNetworkEntity>().query_builder("n");
    listQueryBuilder.where(service::entities::VpnNetworkEntity::column<"id">("n").to_expr() == ruvia::db_expr::value(*defaultNetworkId).cast(ruvia::db_data_type::uuid)).and_where(service::entities::VpnNetworkEntity::column<"deleted_at">("n").is_null());
    if (!actor->superadmin) {
        const auto ownerMatch = service::entities::VpnNetworkEntity::column<"created_by">("n").to_expr() == ruvia::db_expr::value(actor->userId).cast(ruvia::db_data_type::uuid);
        const auto grantMatch = ruvia::db_expr::binary(service::entities::VpnNetworkEntity::column<"id">("n").to_expr().cast(ruvia::db_data_type::text), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(*actor, "vpn_network", "read")))
                                    .is_true();
        listQueryBuilder.and_where(ownerMatch || grantMatch);
    }
    if (keyword && !keyword->empty()) {
        const auto pattern = "%" + std::string(*keyword) + "%";
        listQueryBuilder.and_where(ruvia::pg_expr::ilike(service::entities::VpnNetworkEntity::column<"name">("n").to_expr(), pattern));
    }
    if (status && !status->empty()) {
        listQueryBuilder.and_where(service::entities::VpnNetworkEntity::column<"status">("n").to_expr() == ruvia::db_expr::value(*status));
    }
    ruvia::db_query peerCount;
    peerCount.select(ruvia::db_expr::count())
        .from(service::entities::VpnPeerEntity::table_name(), "p")
        .where(service::entities::VpnPeerEntity::column<"network_id">("p") == service::entities::VpnNetworkEntity::column<"id">("n"))
        .and_where(service::entities::VpnPeerEntity::column<"status">("p").to_expr() != "revoked");
    ruvia::db_query routeCount;
    routeCount.select(ruvia::db_expr::count())
        .from(service::entities::VpnRouteEntity::table_name(), "r")
        .where(service::entities::VpnRouteEntity::column<"network_id">("r") == service::entities::VpnNetworkEntity::column<"id">("n"))
        .and_where(service::entities::VpnRouteEntity::column<"enabled">("r").is_true())
        .and_where(service::entities::VpnRouteEntity::column<"status">("r") == "active");
    listQueryBuilder.select({ { "document", ruvia::pg_expr::jsonb_build_object({ jsonKey("id"), service::entities::VpnNetworkEntity::column<"id">("n").to_expr(), jsonKey("name"), service::entities::VpnNetworkEntity::column<"name">("n").to_expr(), jsonKey("overlayCidr"), service::entities::VpnNetworkEntity::column<"overlay_cidr">("n").to_expr(), jsonKey("hubPublicKey"), service::entities::VpnNetworkEntity::column<"hub_public_key">("n").to_expr(), jsonKey("hubEndpoint"), service::entities::VpnNetworkEntity::column<"hub_endpoint">("n").to_expr(), jsonKey("hubListenPort"), service::entities::VpnNetworkEntity::column<"hub_listen_port">("n").to_expr(), jsonKey("status"), service::entities::VpnNetworkEntity::column<"status">("n").to_expr(), jsonKey("peerCount"), ruvia::db_expr::subquery(peerCount), jsonKey("routeCount"), ruvia::db_expr::subquery(routeCount), jsonKey("createdAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::VpnNetworkEntity::column<"created_at">("n").to_expr() }), jsonKey("updatedAt"), ruvia::db_expr::call("iot_utc_timestamp", { service::entities::VpnNetworkEntity::column<"updated_at">("n").to_expr() }) }) } });
    listQueryBuilder.order_by(service::entities::VpnNetworkEntity::column<"created_at">("n").desc()).add_order_by(service::entities::VpnNetworkEntity::column<"id">("n").desc()).limit(static_cast<std::uint64_t>(paging->pageSize)).offset(static_cast<std::uint64_t>(paging->offset));
    auto [rows, total] = co_await listQueryBuilder.get_many_and_count<entities::NetworkListItem>();
    const auto totalPages = total == 0 ? 0 : 1 + (total - 1) / static_cast<std::uint64_t>(paging->pageSize);
    common::JsonPage result;
    auto& list = result.ensure<"list">();
    list.reserve(rows.size());
    for (auto& row : rows) {
        list.push_back(ruvia::json_value::parse(std::move(row).take<"document">()).value());
    }
    result.set<"total">(static_cast<std::int64_t>(total)).set<"page">(paging->page).set<"pageSize">(paging->pageSize).set<"totalPages">(static_cast<std::int64_t>(totalPages));
    co_return result;
}

} // namespace service::vpn
