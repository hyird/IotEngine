#include "service/modules/vpn/desktop/desktop.service.h"

#include <array>
#include <cstdint>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/system/audit/audit.service.h"
#include "service/modules/vpn/control.internal.h"
#include "service/modules/vpn/desktop/config.service.h"
#include "service/modules/vpn/network/network.internal.h"
#include "service/modules/vpn/query.internal.h"
#include "service/modules/vpn/vpn.entity.h"
#include "service/modules/vpn/vpn.error.h"
#include "service/utils/network.h"

namespace service::vpn {

namespace {
ruvia::task<void> validateSelectedEdges(ruvia::db_transaction& db, std::string_view networkId, const std::vector<std::string>& ids) {
    if (ids.empty()) {
        co_return;
    }
    auto queryBuilder = db.repository<service::edge_node::entities::EdgeNodeEntity>().query_builder("edge");
    queryBuilder.select({ service::edge_node::entities::EdgeNodeEntity::column<"id">("edge").select() }).distinct().join<entities::VpnPeerEntity>(ruvia::db_join_type::inner, "peer", entities::VpnPeerEntity::column<"edge_node_id">("peer") == service::edge_node::entities::EdgeNodeEntity::column<"id">("edge")).join<entities::VpnNetworkEntity>(ruvia::db_join_type::inner, "network", entities::VpnNetworkEntity::column<"id">("network") == entities::VpnPeerEntity::column<"network_id">("peer")).where(service::edge_node::entities::EdgeNodeEntity::column<"id">("edge").in(ids)).and_where(service::edge_node::entities::EdgeNodeEntity::column<"enrollment_status">("edge").to_expr() == "approved").and_where(entities::VpnPeerEntity::column<"peer_type">("peer").to_expr() == "edge").and_where(entities::VpnPeerEntity::column<"status">("peer").to_expr() == "active").and_where(entities::VpnPeerEntity::column<"network_id">("peer").to_expr() == ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid)).and_where(entities::VpnNetworkEntity::column<"status">("network").to_expr() == "enabled").and_where(entities::VpnNetworkEntity::column<"deleted_at">("network").is_null());
    if (co_await queryBuilder.get_count() != ids.size()) {
        service::common::fail(kInvalidRequestErrorCode, "所选 Edge 节点尚未批准或没有可用的 VPN 网络", 400);
    }
}

ruvia::task<void> insertSelectedEdges(ruvia::db_transaction& tx, std::string_view id, const std::vector<std::string>& ids) {
    if (ids.empty()) {
        co_return;
    }
    const std::array<std::string_view, 2> selectionColumns{ entities::VpnPeerEdgeSelectionEntity::column_name<"peer_id">(), entities::VpnPeerEdgeSelectionEntity::column_name<"edge_node_id">() };
    auto selectionBuilder = tx.repository<entities::VpnPeerEdgeSelectionEntity>().insert_builder();
    ruvia::db_values_builder selectionValues(selectionColumns);
    for (const auto& edge : ids) {
        selectionValues.row({ ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(edge).cast(ruvia::db_data_type::uuid) });
    }
    selectionBuilder.insert_from(selectionColumns, selectionValues.query());
    (void)co_await selectionBuilder.execute();
}
} // namespace

ruvia::task<VpnDesktopConfig> VpnDesktopService::enroll(service::middleware::RequestContext& c, const VpnDesktopPeerBody& payload) {
    const std::string name(payload.get<"name">().view());
    const std::string publicKey(payload.get<"publicKey">().view());
    if (!service::common::wireguard::validManagedKey(publicKey)) {
        service::common::fail(kInvalidRequestErrorCode, "WireGuard 公钥格式无效", 400);
    }
    const auto ids = normalizeVpnNodeIds(payload.get<"edgeNodeIds">());
    {
        auto preNetworkBuilder = db(c).repository<entities::VpnNetworkEntity>().query_builder();
        preNetworkBuilder.select({ { "id", ruvia::db_expr::column(entities::VpnNetworkEntity::column_name<"id">()).cast(ruvia::db_data_type::text) } })
            .where(ruvia::db_expr::column(entities::VpnNetworkEntity::column_name<"name">()) == service::message::vpn::kDefaultNetworkName)
            .and_where(ruvia::db_expr::column(entities::VpnNetworkEntity::column_name<"status">()) == "enabled")
            .and_where(ruvia::db_expr::column(entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null());
        const auto networkId = co_await preNetworkBuilder.get_scalar<std::string>();
        if (!networkId) {
            service::common::fail(kNotFoundErrorCode, "VPN 网络不存在或已停用", 404);
        }
        co_await requireDesktopSelectionAccess(c, *networkId, ids);
        co_await reclaimBeforeAllocation(c, *networkId);
    }

    struct Enrollment final {
        std::string id;
        bool created;
    };

    const auto enrollPeer = [&c, &name, &publicKey, &ids](ruvia::db_transaction& tx) -> ruvia::task<Enrollment> {
        co_await ruvia::pg_transaction(tx).advisory_lock(service::message::lock::kVpnAddressAllocation);
        auto existingQueryBuilder = tx.repository<entities::VpnPeerEntity>().query_builder();
        existingQueryBuilder.select({ { "id", ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"id">()).cast(ruvia::db_data_type::text) }, { "user_id", ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"user_id">()).cast(ruvia::db_data_type::text) }, entities::VpnPeerEntity::column<"status">().select(), entities::VpnPeerEntity::column<"client_managed">().select() }).where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"public_key">()) == publicKey).lock({ .mode_ = ruvia::db_row_lock::update });
        if (auto existing = co_await existingQueryBuilder.get_first()) {
            auto& row = *existing;
            if (row.is_null<"user_id">() || row.get<"user_id">() != c.userId || !row.get<"client_managed">()) {
                service::common::fail(kAddressConflictErrorCode, "该 WireGuard 公钥已经被使用", 409);
            }
            if (row.get<"status">() == "revoked") {
                service::common::fail(kRegistrationRevokedErrorCode, "该 Windows VPN 注册已撤销", 410);
            }
            if (row.get<"status">() != "active") {
                service::common::fail(kAddressConflictErrorCode, "该 WireGuard 公钥已经被使用", 409);
            }
            const auto& id = row.get<"id">();
            auto touchBuilder = tx.repository<entities::VpnPeerEntity>().update_builder();
            touchBuilder.set(entities::VpnPeerEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
            (void)co_await touchBuilder.execute();
            co_return Enrollment{ std::move(row).take<"id">(), false };
        }
        auto networkQueryBuilder = tx.repository<entities::VpnNetworkEntity>().query_builder();
        networkQueryBuilder.select({ { "id", ruvia::db_expr::column(entities::VpnNetworkEntity::column_name<"id">()).cast(ruvia::db_data_type::text) }, entities::VpnNetworkEntity::column<"overlay_cidr">().select() }).where(ruvia::db_expr::column(entities::VpnNetworkEntity::column_name<"name">()) == service::message::vpn::kDefaultNetworkName).and_where(ruvia::db_expr::column(entities::VpnNetworkEntity::column_name<"status">()) == "enabled").and_where(ruvia::db_expr::column(entities::VpnNetworkEntity::column_name<"deleted_at">()).is_null()).lock({ .mode_ = ruvia::db_row_lock::share });
        auto network = co_await networkQueryBuilder.get_first();
        if (!network) {
            service::common::fail(kNotFoundErrorCode, "VPN 网络不存在或已停用", 404);
        }
        auto networkId = std::move(*network).take<"id">();
        const auto overlay = service::utils::network::parseCidr(network->get<"overlay_cidr">(), 16, 30);
        if (!overlay) {
            service::common::fail(kConfigCorruptedErrorCode, "VPN 网络 Overlay 配置损坏", 500);
        }
        co_await validateSelectedEdges(tx, networkId, ids);
        auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
        const auto assigned = co_await allocateAddressFromDb(tx, networkId, *overlay);
        const auto assignedText = service::utils::network::formatIpv4(assigned);
        const std::array<std::string_view, 10> insertColumns{ entities::VpnPeerEntity::column_name<"id">(), entities::VpnPeerEntity::column_name<"network_id">(), entities::VpnPeerEntity::column_name<"peer_type">(), entities::VpnPeerEntity::column_name<"user_id">(), entities::VpnPeerEntity::column_name<"name">(), entities::VpnPeerEntity::column_name<"public_key">(), entities::VpnPeerEntity::column_name<"assigned_ipv4">(), entities::VpnPeerEntity::column_name<"allowed_routes">(), entities::VpnPeerEntity::column_name<"status">(), entities::VpnPeerEntity::column_name<"client_managed">() };
        auto insertBuilder = tx.repository<entities::VpnPeerEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(networkId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value("windows"), ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid), ruvia::db_expr::value(name), ruvia::db_expr::value(publicKey), ruvia::db_expr::value(assignedText).cast(ruvia::db_data_type::inet), ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value("active"), ruvia::db_expr::value(true) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        co_await insertSelectedEdges(tx, id, ids);
        co_return Enrollment{ std::move(id), true };
    };
    const auto [id, created] = co_await infra::database::commitOrRecover(infra::database::onLock(c, message::lock::kVpnAddressAllocation), enrollPeer, [&](const Enrollment&) {
        common::changed(c, message::vpn::kHubReleaseTopic);
    });
    co_await reconcileHub(c);
    if (created) {
        co_await service::audit::recordSuccess(db(c), c.worker_state<service::common::UuidV7State>(), c.userId, "vpn.desktop.enroll", "vpn_peer", id);
    }
    auto config = co_await VpnDesktopConfigService::config(c, id);
    co_return std::move(config.document);
}

ruvia::task<VpnDesktopConfig> VpnDesktopService::updateSelection(service::middleware::RequestContext& c, std::string_view id, const VpnDesktopSelectionBody& payload) {
    service::common::requireUuid(kInvalidRequestErrorCode, id, "VPN Peer ID 无效");
    const auto ids = normalizeVpnNodeIds(payload.get<"edgeNodeIds">());
    {
        auto preParentBuilder = db(c).repository<entities::VpnPeerEntity>().query_builder();
        preParentBuilder.select({ { "network_id", ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) } })
            .where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
            .and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"user_id">()) == ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid))
            .and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"peer_type">()) == "windows")
            .and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"client_managed">()) == true)
            .and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"status">()) == "active");
        const auto networkId = co_await preParentBuilder.get_scalar<std::string>();
        if (!networkId) {
            service::common::fail(kNotFoundErrorCode, "Windows VPN 配置不存在或不属于当前用户", 404);
        }
        co_await requireDesktopSelectionAccess(c, *networkId, ids);
    }
    const auto select = [&c, id, &ids](ruvia::db_transaction& tx) -> ruvia::task<std::string> {
        auto parentBuilder = tx.repository<entities::VpnPeerEntity>().query_builder();
        parentBuilder.select({ { "network_id", ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"network_id">()).cast(ruvia::db_data_type::text) } }).where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"user_id">()) == ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"peer_type">()) == "windows").and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"client_managed">()) == true).and_where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"status">()) == "active").lock({ .mode_ = ruvia::db_row_lock::update });
        parentBuilder.add_select({ entities::VpnPeerEntity::column<"id">().select() });
        auto parent = co_await parentBuilder.get_first();
        if (!parent) {
            service::common::fail(kNotFoundErrorCode, "Windows VPN 配置不存在或不属于当前用户", 404);
        }
        co_await validateSelectedEdges(tx, parent->get<"network_id">(), ids);
        auto removalBuilder = tx.repository<entities::VpnPeerEdgeSelectionEntity>().delete_builder();
        removalBuilder.where(ruvia::db_expr::column(entities::VpnPeerEdgeSelectionEntity::column_name<"peer_id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        (void)co_await removalBuilder.execute();
        co_await insertSelectedEdges(tx, id, ids);
        auto touchBuilder = tx.repository<entities::VpnPeerEntity>().update_builder();
        touchBuilder.set(entities::VpnPeerEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::VpnPeerEntity::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        (void)co_await touchBuilder.execute();
        co_return std::move(*parent).take<"id">();
    };
    const auto changedPeer = co_await infra::database::commitOrRecover(infra::database::onRow<entities::VpnPeerEntity>(c, id), select, [&](const std::string& peer) {
        common::changed(c, message::vpn::kHubReleaseTopic);
        common::changed(c, message::live::topic::kVpnDesktop, peer);
    });
    common::changed(c, message::live::topic::kVpnDesktop, changedPeer);
    co_await reconcileHub(c);
    co_await service::audit::recordSuccess(db(c), c.worker_state<service::common::UuidV7State>(), c.userId, "vpn.desktop.select", "vpn_peer", id);
    auto config = co_await VpnDesktopConfigService::config(c, id);
    co_return std::move(config.document);
}

ruvia::task<void> VpnDesktopService::revoke(service::middleware::RequestContext& c, std::string_view id) {
    using Peer = entities::VpnPeerEntity;
    service::common::requireUuid(kInvalidRequestErrorCode, id, "VPN Peer ID 无效");
    enum class Release : std::uint8_t { Started,
                                        Pending,
                                        Confirmed };
    std::string peerId;
    const auto revoke = [&c, id, &peerId](ruvia::db_transaction& tx) -> ruvia::task<Release> {
        auto existingBuilder = tx.repository<Peer>().query_builder();
        existingBuilder
            .select({ Peer::column<"status">().select(), Peer::column<"release_id">().select(), Peer::column<"id">().select() })
            .where(ruvia::db_expr::column(Peer::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid))
            .and_where(ruvia::db_expr::column(Peer::column_name<"user_id">()) == ruvia::db_expr::value(c.userId).cast(ruvia::db_data_type::uuid))
            .and_where(ruvia::db_expr::column(Peer::column_name<"peer_type">()) == "windows")
            .and_where(ruvia::db_expr::column(Peer::column_name<"client_managed">()) == true)
            .lock({ .mode_ = ruvia::db_row_lock::update });
        auto peer = co_await existingBuilder.get_first();
        if (!peer) {
            service::common::fail(kNotFoundErrorCode, "Windows VPN 配置不存在或不属于当前用户", 404);
        }
        peerId = std::move(*peer).take<"id">();
        if (peer->get<"status">() == "revoked") {
            co_return peer->is_null<"release_id">() ? Release::Confirmed : Release::Pending;
        }
        auto updateBuilder = tx.repository<Peer>().update_builder();
        updateBuilder
            .set(Peer::column<"status">().set("revoked"))
            .set(Peer::column<"revoked_at">().set_now())
            .set(Peer::column<"updated_at">().set_now())
            .where(ruvia::db_expr::column(Peer::column_name<"id">()) == ruvia::db_expr::value(id).cast(ruvia::db_data_type::uuid));
        (void)co_await updateBuilder.execute();
        co_return Release::Started;
    };
    const auto release = co_await infra::database::commitOrRecover(infra::database::onRow<Peer>(c, id), revoke, [&](Release state) {
        if (state != Release::Confirmed) {
            common::changed(c, message::vpn::kHubReleaseTopic);
            common::changed(c, message::live::topic::kVpnDesktop, peerId);
        }
    });
    if (release == Release::Started) {
        common::changed(c, message::live::topic::kVpnDesktop, peerId);
    }
    if (release != Release::Confirmed) {
        co_await reconcileHub(c);
    }
    (void)co_await redis(c).del(service::message::vpn::desktopSessionKey(peerId));
    if (release == Release::Started) {
        co_await service::audit::recordSuccess(db(c), c.worker_state<service::common::UuidV7State>(), c.userId, "vpn.desktop.revoke", "vpn_peer", id);
    }
}

} // namespace service::vpn
