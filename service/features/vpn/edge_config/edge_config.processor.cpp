#include "service/features/vpn/edge_config/edge_config.processor.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <edge.pb.h>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/context.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>

#include "service/common/edge/edge.message.h"
#include "service/common/live/change.port.h"
#include "service/common/messaging/envelope.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/vpn/edge_config/edge_config.entity.h"
#include "service/features/vpn/peers/peers.processor.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/vpn/vpn.tables.entity.h"
#include "service/utils/crypto.h"

namespace service::vpn::edge_config {

ruvia::task<void> applyConfigResult(ruvia::web_worker_context& context, const service::message::vpn::EdgeConfigResult& result) {
    if (!result.get<"enabled">()) {
        co_return;
    }
    using Route = service::vpn::entities::VpnRouteEntity;
    using PeerRow = service::vpn::entities::VpnPeerEntity;
    const auto peerId = result.get<"peerId">().view();
    const auto applied = result.get<"applied">();
    const auto status = applied ? "active" : "error";
    const auto lastError = applied ? std::string_view{} : result.get<"errorMessage">().view();
    // The LAN can disappear before the replacement revision is queued.
    // Even a current ACK applies only to routes eligible for that request.
    bool effectiveChange = false;
    std::string networkId;
    const auto project = [&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        // A receipt changes only this peer's routes, never the address pool.
        // Lock the version before its routes, as in mapping and publication.
        auto revision = transaction.repository<PeerRow>().query_builder();
        revision.select({ PeerRow::column<"id">().select() })
            .where(PeerRow::column<"id">() == peerId)
            .and_where(PeerRow::column<"status">() == "active")
            .and_where(PeerRow::column<"config_revision">() == result.get<"configVersion">())
            .lock({ .mode_ = ruvia::db_row_lock::update });
        if (!co_await revision.get_first()) {
            co_return;
        }
        auto updateBuilder = transaction.repository<Route>().update_builder("route");
        // Read the old status in the same statement. An updated error message
        // affects the page, not WireGuard AllowedIPs or the firewall.
        ruvia::pg_write_query_builder(updateBuilder).update_from<Route>("previous");
        updateBuilder.set(Route::column<"status">().set(status))
            .set(Route::column<"last_error">().set(lastError))
            .set(Route::column<"updated_at">().set_now())
            .where(Route::column<"id">("route") == Route::column<"id">("previous"))
            .and_where(Route::column<"edge_peer_id">("route") == peerId)
            .and_where(Route::column<"enabled">("route").is_true())
            .and_where(Route::column<"status">("route") != "disabled")
            .and_where((Route::column<"status">("route") != status) || (Route::column<"last_error">("route") != lastError));
        updateBuilder.returning({ Route::column<"network_id">("route").select(), Route::column<"status">("previous").select() });
        auto changed = co_await updateBuilder.get_many();
        effectiveChange = std::ranges::any_of(changed, [status](const Route& route) {
            return route.get<"status">() != status;
        });
        // 同一 Edge Peer 的所有路由都属于同一个网络。
        if (!changed.empty()) {
            networkId = std::move(changed[0]).take<"network_id">();
        }
    };
    co_await infra::database::commitAndNotify(infra::database::onRow<PeerRow>(context, peerId), project, [&] {
        if (effectiveChange) {
            common::changed(context, message::vpn::kHubReleaseTopic);
        }
        if (!networkId.empty()) {
            common::changed(context, message::live::topic::kVpn, networkId);
        }
    });
}

namespace {

template <typename Context>
ruvia::task<void> queueEdgeConfig(
    Context& c,
    std::string_view peerId,
    bool demanded,
    std::string_view sessionEpoch
) {
    using PeerRow = service::vpn::entities::VpnPeerEntity;
    using Network = service::vpn::entities::VpnNetworkEntity;
    using Route = service::vpn::entities::VpnRouteEntity;
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using Task = service::edge_node::entities::EdgeTaskEntity;

    // Capability reports and desktop demand changes may arrive on different
    // Workers. Serialize revisions without sharing their connections or state.
    struct Dispatch final {
        std::string nodeId;
        std::string wire;
        std::string requestId;
        bool created{};
    };

    const auto publish = [&c, peerId, sessionEpoch, demanded](ruvia::db_transaction& configuration) -> ruvia::task<std::optional<Dispatch>> {
        // Serialize with mapping, receipts and expiry on the peer itself.
        // Dispatch never allocates an address or a virtual subnet.
        const auto capability = ruvia::db_expr::call(
            "lower",
            { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_path_text(Node::column<"capability">("e").to_expr(), { "vpn", "supportsVpn" }), ruvia::db_expr::value("") }) }
        );
        auto peerBuilder = configuration.template repository<service::vpn::entities::VpnPeerEntity>().query_builder("p");
        peerBuilder.select({ PeerRow::column<"edge_node_id">("p").select(), { "assigned_ipv4", ruvia::db_expr::call("host", { PeerRow::column<"assigned_ipv4">("p").to_expr() }) }, PeerRow::column<"config_revision">("p").select(), PeerRow::column<"status">("p").select(), Network::column<"hub_public_key">("n").select(), Network::column<"hub_endpoint">("n").select(), Network::column<"hub_listen_port">("n").select(), { "created_by", (ruvia::db_expr::coalesce({ Network::column<"created_by">("n").to_expr(), Node::column<"approved_by">("e").to_expr() })).cast(ruvia::db_data_type::text) }, Network::column<"status">("n").as("network_status") }).template join<Network>(ruvia::db_join_type::inner, "n", Network::column<"id">("n") == PeerRow::column<"network_id">("p")).template join<Node>(ruvia::db_join_type::inner, "e", Node::column<"id">("e") == PeerRow::column<"edge_node_id">("p")).and_where(PeerRow::column<"id">("p").to_expr() == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid)).and_where(PeerRow::column<"peer_type">("p") == "edge").and_where(Node::column<"enrollment_status">("e") == "approved").and_where(ruvia::db_expr::binary(capability, ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("true"), ruvia::db_expr::value("t"), ruvia::db_expr::value("1") })).is_true());
        peerBuilder.add_select({ PeerRow::column<"public_key">("p").select(), PeerRow::column<"config_pending_by">("p").select() });
        // A staged registration reserves its address but has not committed
        // route mapping. It has no active configuration to disable.
        peerBuilder.and_where((PeerRow::column<"status">("p") != "revoked") || PeerRow::column<"revoked_at">("p").is_not_null())
            .lock({ .mode_ = ruvia::db_row_lock::update });
        if (!sessionEpoch.empty()) {
            const auto report = Node::column<"capability">("e").to_expr();
            peerBuilder.and_where(ruvia::pg_expr::json_text_equals(report, "reportEpoch", sessionEpoch))
                .and_where((PeerRow::column<"status">("p") == "revoked") || ((PeerRow::column<"status">("p") == "active") && (ruvia::pg_expr::json_path_text(report, { "vpn", "publicKey" }) == PeerRow::column<"public_key">("p").to_expr())));
        }
        auto peer = co_await peerBuilder.template get_first<persistence::EdgePeerConfig>();
        if (!peer) {
            co_return std::nullopt;
        }

        auto nodeId = std::move(*peer).template take<"edge_node_id">();
        auto& uuidState = c.template worker_state<service::common::UuidV7State>();
        auto envelope = service::edge::protocol::outbound(service::infra::nextUuidV7(uuidState), service::message::utcNowMilliseconds(), c.template worker_state<service::edge::config::PlatformIdentity>().id, nodeId);
        auto* request = envelope.mutable_vpn_config_request();
        request->set_enabled(demanded && peer->template get<"status">() == "active" && peer->template get<"network_status">() == "enabled");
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
        const bool reserved = !peer->template is_null<"config_pending_by">();
        if (!reserved) {
            const bool revoked = peer->template get<"status">() == "revoked";
            const auto version = std::to_string(revision);
            const auto body = Task::column<"request">().to_expr();
            const auto status = Task::column<"status">();
            auto matching = configuration.template repository<Task>().query_builder();
            matching.select({ Task::column<"id">().select(), status.select() })
                .where(Task::column<"node_id">() == nodeId)
                .and_where(Task::column<"task_type">() == "vpn")
                .and_where(ruvia::pg_expr::json_text_equals(body, "peerId", peerId))
                .and_where(ruvia::pg_expr::json_text_equals(body, "configVersion", version));
            if (revoked) {
                matching.and_where(ruvia::pg_expr::json_text_equals(body, "enabled", "false"));
            } else {
                matching.and_where(ruvia::pg_expr::json_text_equals(body, "configHash", configHash));
            }
            // Only the receiving session owns the in-flight deadline. A
            // confirmed revocation never needs reapplying on a new session.
            auto delivered = status.in({ "succeeded", "running" });
            if (!sessionEpoch.empty()) {
                delivered = delivered && ruvia::pg_expr::json_text_equals(body, "sessionEpoch", sessionEpoch);
                if (revoked) {
                    delivered = delivered || (status == "succeeded");
                }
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
            requestId = service::infra::nextUuidV7(uuidState);
        }
        std::uint8_t requestBytes[16]{};
        if (!service::common::uuidBytes(requestId, requestBytes)) {
            throw std::runtime_error("Invalid persisted VPN task identity");
        }
        request->set_request_id(service::edge::protocol::bytes(requestBytes, sizeof(requestBytes)));
        const auto nextVersion = created && !reserved ? revision + 1 : revision;
        request->set_config_version(static_cast<std::uint64_t>(nextVersion));
        auto wire = service::edge::protocol::encode(envelope);
        if (wire.empty()) {
            throw std::runtime_error("Cannot encode VPN task");
        }
        if (!created) {
            co_return Dispatch{ .nodeId = std::move(nodeId), .wire = std::move(wire), .requestId = std::move(requestId) };
        }
        std::string createdBy;
        if (reserved) {
            createdBy = std::move(*peer).template take<"config_pending_by">();
        } else if (!peer->template is_null<"created_by">()) {
            createdBy = std::move(*peer).template take<"created_by">();
        } else {
            // An operator can configure a legacy node with no recorded
            // approver. A reconnect must still recover its last task.
            auto previous = configuration.template repository<Task>().query_builder();
            const auto body = Task::column<"request">().to_expr();
            previous.select({ Task::column<"created_by">().select() })
                .where(Task::column<"node_id">() == nodeId)
                .and_where(Task::column<"task_type">() == "vpn")
                .and_where(ruvia::pg_expr::json_text_equals(body, "peerId", peerId))
                .and_where(ruvia::pg_expr::json_text_equals(body, "configVersion", std::to_string(revision)))
                .limit(1);
            auto actor = co_await previous.template get_scalar<std::string>();
            if (!actor) {
                co_return std::nullopt;
            }
            createdBy = std::move(*actor);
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
        auto revisionBuilder = configuration.template repository<service::vpn::entities::VpnPeerEntity>().update_builder();
        revisionBuilder.set(PeerRow::column<"config_revision">().set(nextVersion))
            .set(PeerRow::column<"config_pending_by">().set_null())
            .set(PeerRow::column<"updated_at">().set_now())
            .where(PeerRow::column<"id">() == peerId);
        (void)co_await revisionBuilder.execute();
        co_return Dispatch{ .nodeId = std::move(nodeId), .wire = std::move(wire), .requestId = std::move(requestId), .created = true };
    };
    const auto dispatch = co_await infra::database::commitAndNotify(infra::database::onRow<PeerRow>(c, peerId), publish, [&](const std::optional<Dispatch>& change) {
        if (change && change->created) {
            common::changed(c, message::live::topic::kEdge, change->nodeId);
        }
    });
    if (dispatch) {
        co_await service::edge::dispatch::enqueue(c, dispatch->nodeId, service::message::edge::vpnQueueKey(dispatch->nodeId), dispatch->wire, service::edge::Queue::Vpn);
        // Do not keep enqueuing an offline node's pending task on unrelated
        // changes. A gateway claim or superseding revision wins over this ACK.
        auto ack = db(c).template repository<Task>().update_builder();
        const auto body = Task::column<"request">().to_expr();
        ack.set(Task::column<"request">().set(ruvia::pg_expr::jsonb_set(body, { "enqueued" }, ruvia::db_expr::value("true").cast(ruvia::db_data_type::jsonb))))
            .where(Task::column<"id">() == dispatch->requestId)
            .and_where(Task::column<"status">() == "pending")
            .and_where(ruvia::pg_expr::json_get_text(body, "enqueued").is_null());
        if ((co_await ack.execute()).affected_rows() != 0) {
            common::changed(c, message::live::topic::kEdge, dispatch->nodeId);
        }
    }
}

} // namespace

template <typename Context>
ruvia::task<void> synchronizeEdgeDemand(Context& context, const DesktopDemand& demand, Delivery delivery) {
    using PeerRow = service::vpn::entities::VpnPeerEntity;
    using Task = service::edge_node::entities::EdgeTaskEntity;
    ruvia::db_query latest;
    latest
        .select(ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "enabled"))
        .from(Task::table_name(), "task")
        .and_where(Task::column<"task_type">("task") == "vpn")
        // A crash after SQL commit and before enqueue must redeliver the
        // pending task by ID, even when its desired state has not changed.
        .and_where((Task::column<"status">("task") != "pending") || ruvia::pg_expr::json_text_equals(Task::column<"request">("task").to_expr(), "enqueued", "true"))
        .and_where(ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "peerId") == (PeerRow::column<"id">("peer").to_expr()).cast(ruvia::db_data_type::text))
        .and_where(Task::column<"node_id">("task") == PeerRow::column<"edge_node_id">("peer"))
        .and_where(ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "configVersion") == PeerRow::column<"config_revision">("peer").to_expr().cast(ruvia::db_data_type::text))
        .limit(1);
    auto peersBuilder = db(context).template repository<service::vpn::entities::VpnPeerEntity>().query_builder("peer");
    peersBuilder.select({ { "id", (PeerRow::column<"id">("peer").to_expr()).cast(ruvia::db_data_type::text) } }).add_select({ { "previous_enabled", ruvia::db_expr::subquery(latest) } }).and_where(PeerRow::column<"peer_type">("peer") == "edge");
    peersBuilder.and_where((PeerRow::column<"status">("peer") != "revoked") || PeerRow::column<"revoked_at">("peer").is_not_null());
    const auto rows = co_await peersBuilder.template get_many<persistence::EdgePeerDemand>();
    for (const auto& row : rows) {
        const auto& peerId = row.template get<"id">();
        const bool desired = demand.edgePeers.contains(peerId);
        const bool activated = std::ranges::find(delivery.activated, peerId) != delivery.activated.end();
        if (activated || row.template is_null<"previous_enabled">() ||
            row.template get<"previous_enabled">() != (desired ? "true" : "false")) {
            co_await queueEdgeConfig(context, peerId, desired, activated ? delivery.sessionEpoch : std::string_view{});
        }
    }
}

template ruvia::task<void> synchronizeEdgeDemand(ruvia::context&, const DesktopDemand&, Delivery);
template ruvia::task<void> synchronizeEdgeDemand(ruvia::web_worker_context&, const DesktopDemand&, Delivery);

} // namespace service::vpn::edge_config
