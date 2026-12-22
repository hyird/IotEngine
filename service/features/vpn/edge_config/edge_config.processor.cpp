#include "service/features/vpn/edge_config/edge_config.processor.h"

#include <array>
#include <cstdint>
#include <edge.pb.h>
#include <optional>
#include <string>
#include <utility>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/edge/edge.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/worker.h"
#include "service/features/edge/edge.config.h"
#include "service/features/edge/edge.protocol.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/live/live.processor.h"
#include "service/features/vpn/edge_config/edge_config.entity.h"
#include "service/features/vpn/peers/peers.processor.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/vpn/vpn.tables.entity.h"
#include "service/utils/crypto.h"
#include "service/utils/uuid.h"

namespace service::vpn::edge_config {

ruvia::task<void> applyConfigResult(ruvia::web_worker_context& context, const service::message::vpn::EdgeConfigResult& result) {
    if (!result.get<"enabled">()) {
        co_return;
    }
    using Route = service::vpn::entities::VpnRouteEntity;
    using PeerRow = service::vpn::entities::VpnPeerEntity;
    const auto peerId = result.get<"peerId">().view();
    ruvia::db_query revision;
    revision.select(ruvia::db_expr::column(PeerRow::column<"config_revision">().name()))
        .from(service::vpn::entities::VpnPeerEntity::table_name())
        .where(ruvia::db_expr::column(PeerRow::column<"id">().name()) == (ruvia::db_expr::value(peerId)).cast(ruvia::db_data_type::uuid));
    const auto applied = result.get<"applied">();
    const auto status = applied ? "active" : "error";
    const auto lastError = applied ? std::string_view{} : result.get<"errorMessage">().view();
    // The LAN can disappear before the replacement revision is queued.
    // Even a current ACK applies only to routes eligible for that request.
    auto updateBuilder = db(context).template repository<service::vpn::entities::VpnRouteEntity>().update_builder("route");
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

template <typename Context>
ruvia::task<void> queueEdgeConfig(
    Context& c,
    std::string_view peerId,
    std::string_view actorId,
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
        bool created;
    };

    const auto demand = co_await peers::desktopDemand(db(c), redis(c));
    const bool demanded = demand.edgePeers.contains(std::string(peerId));
    const auto dispatch = co_await db(c, "coordination").in_transaction([&c, peerId, actorId, sessionEpoch, demanded](ruvia::db_transaction& configuration) -> ruvia::task<std::optional<Dispatch>> {
        co_await ruvia::pg_transaction(configuration).advisory_lock(peerId, service::message::lock::kVpnEdgeConfigSeed);
        const auto capability = ruvia::db_expr::call(
            "lower",
            { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_path_text(Node::column<"capability">("e").to_expr(), { "vpn", "supportsVpn" }), ruvia::db_expr::value("") }) }
        );
        auto peerBuilder = configuration.template repository<service::vpn::entities::VpnPeerEntity>().query_builder("p");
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
        auto revisionBuilder = configuration.template repository<service::vpn::entities::VpnPeerEntity>().update_builder();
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

template <typename Context>
ruvia::task<void> synchronizeEdgeDemand(Context& context, const DesktopDemand& demand) {
    using PeerRow = service::vpn::entities::VpnPeerEntity;
    using Task = service::edge_node::entities::EdgeTaskEntity;
    ruvia::db_query latest;
    latest
        .select(ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "enabled"))
        .from(Task::table_name(), "task")
        .and_where(Task::column<"task_type">("task") == "vpn")
        .and_where(ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "peerId") == (PeerRow::column<"id">("peer").to_expr()).cast(ruvia::db_data_type::text))
        .and_where(Task::column<"node_id">("task") == PeerRow::column<"edge_node_id">("peer"))
        .and_where(ruvia::pg_expr::json_get_text(Task::column<"request">("task").to_expr(), "configVersion") == PeerRow::column<"config_revision">("peer").to_expr().cast(ruvia::db_data_type::text))
        .limit(1);
    auto peersBuilder = db(context).template repository<service::vpn::entities::VpnPeerEntity>().query_builder("peer");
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

template ruvia::task<void> queueEdgeConfig(ruvia::context&, std::string_view, std::string_view, std::string_view);
template ruvia::task<void> queueEdgeConfig(ruvia::web_worker_context&, std::string_view, std::string_view, std::string_view);

template ruvia::task<void> synchronizeEdgeDemand(ruvia::context&, const DesktopDemand&);
template ruvia::task<void> synchronizeEdgeDemand(ruvia::web_worker_context&, const DesktopDemand&);

} // namespace service::vpn::edge_config
