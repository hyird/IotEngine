#include "service/features/vpn/vpn.processor.h"

#include <algorithm>
#include <exception>
#include <utility>

#include <ruvia/blocking_pool.h>
#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/model_scalars.h>
#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/edge/edge.message.h"
#include "service/common/http.h"
#include "service/common/redis_scope.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/vpn/edge_config/edge_config.processor.h"
#include "service/features/vpn/identity/identity.processor.h"
#include "service/features/vpn/peers/peers.processor.h"
#include "service/features/vpn/routes/routes.processor.h"
#include "service/features/vpn/vpn.entity.h"
#include "service/features/vpn/wireguard/wireguard.transport.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"

namespace service::vpn {

VpnHubService::VpnHubService(wireguard::HubConfig fallback, std::string instanceId, service::message::RedisChannelScope channels, bool hubEnabled)
    : fallback_(std::move(fallback)), instanceId_(std::move(instanceId)), channels_(channels), hubEnabled_(hubEnabled) {}

std::string VpnHubService::scheduleChannel() const {
    return service::message::vpn::hubScheduleChannel(channels_, instanceId_);
}

ruvia::task<void> VpnHubService::initialize(ruvia::web_worker_context& context) {
    return updateSchedule(context, "initialize");
}

ruvia::task<void> VpnHubService::scheduleImmediate(ruvia::web_worker_context& context) {
    return updateSchedule(context, "trigger");
}

ruvia::task<std::optional<std::chrono::milliseconds>> VpnHubService::nextDeadline(ruvia::web_worker_context& context) {
    const auto key = service::message::vpn::hubScheduleKey(instanceId_);
    const std::string_view keys[]{ key };
    static const ruvia::redis_script script{ persistence::kHubScheduleReadScript };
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

ruvia::task<void> VpnHubService::executeDue(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        co_return;
    }
    const auto key = service::message::vpn::hubScheduleKey(instanceId_);
    const auto channel = scheduleChannel();
    const std::string_view keys[]{ key, channel };
    static const ruvia::redis_script script{ persistence::kHubScheduleClaimScript };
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

ruvia::task<void> VpnHubService::queueEdgeConfig(ruvia::context& context, std::string_view peerId, std::string_view actorId, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "VPN background operation cancelled", 503);
    }
    if (!ruvia::uuid::try_parse(peerId) || !ruvia::uuid::try_parse(actorId)) {
        service::common::fail(10002, "VPN Edge 配置请求无效", 400);
    }
    co_await edge_config::queueEdgeConfig(context, peerId, actorId);
}

ruvia::task<void> VpnHubService::syncEdgeRoutes(ruvia::context& context, const service::message::vpn::EdgeRouteSync& request, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "VPN background operation cancelled", 503);
    }
    if (!ruvia::uuid::try_parse(request.get<"peerId">().view()) ||
        !ruvia::uuid::try_parse(request.get<"networkId">().view()) ||
        !ruvia::uuid::try_parse(request.get<"edgeNodeId">().view()) ||
        !ruvia::uuid::try_parse(request.get<"actorId">().view())) {
        service::common::fail(10002, "VPN 路由同步请求无效", 400);
    }
    co_await routes::syncEdgeRoutes(context, request.get<"peerId">().view(), request.get<"networkId">().view(), request.get<"edgeNodeId">().view(), request.get<"actorId">().view());
}

template <typename Context>
ruvia::task<service::message::vpn::RuntimeStatus> VpnHubService::reconcileStatus(Context& context, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "VPN background operation cancelled", 503);
    }
    const auto result = co_await reconcile(context, stop);
    if (result.supported && !result.configured && result.code != "hub_config_missing") {
        service::common::fail(21005, "VPN Hub reconciliation failed: " + result.message, 503);
    }
    service::message::vpn::RuntimeStatus status;
    status.set<"platformSupported">(result.supported);
    status.set<"configured">(result.configured);
    status.set<"code">(result.code);
    status.set<"message">(result.message);
    status.set<"runtimePeerCount">(static_cast<std::int64_t>(result.peerCount));
    co_return status;
}

ruvia::task<void> VpnHubService::removePeer(ruvia::context& context, std::string_view publicKey, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "VPN background operation cancelled", 503);
    }
    // Format-only validation: a key already on the interface must stay removable.
    if (!service::common::wireguard::validKey(publicKey)) {
        service::common::fail(10002, "WireGuard Peer 公钥无效", 400);
    }
    co_await db(context, "coordination").with_options({ .stop_token_ = stop }).in_transaction([this, &context, publicKey, stop](ruvia::db_transaction& ownership) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(ownership).advisory_lock(service::message::lock::kVpnReconciliation);
        const auto config = co_await VpnHubKeyService::loadOrInitialize(context, fallback_);
        if (config) {
            const auto result = (co_await ruvia::run_blocking_joined(
                                     context.worker(),
                                     [hubConfig = *config, key = std::string(publicKey)]() {
                                         return wireguard::controller().removePeer(hubConfig, key);
                                     },
                                     { .stop_token_ = stop }
                                 ))
                                    .take_value();
            if (result.supported && !result.configured) {
                service::common::fail(21005, "VPN Hub peer removal failed: " + result.message, 503);
            }
        }
    });
}

ruvia::task<void> VpnHubService::notifyEdgeCapability(ruvia::web_worker_context& context, const service::message::vpn::EdgeCapability& request, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "VPN background operation cancelled", 503);
    }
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
}

ruvia::task<void> VpnHubService::notifyEdgeConfigResult(ruvia::web_worker_context& context, const service::message::vpn::EdgeConfigResult& request, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "VPN background operation cancelled", 503);
    }
    if (!ruvia::uuid::try_parse(request.get<"peerId">().view())) {
        service::common::fail(10002, "VPN Edge 配置结果无效", 400);
    }
    try {
        co_await edge_config::applyConfigResult(context, request);
    } catch (const std::exception& error) {
        LOG_ERROR << "VPN edge config result for peer " << request.get<"peerId">().view()
                  << " failed: " << error.what();
        throw;
    }
}

template <typename Context>
ruvia::task<void> VpnHubService::updateSchedule(Context& context, std::string_view action, std::optional<std::int64_t> desktop) {
    const auto key = service::message::vpn::hubScheduleKey(instanceId_);
    const auto channel = scheduleChannel();
    const auto deadline = desktop ? std::to_string(*desktop) : std::string{};
    const std::string_view keys[]{ key, channel };
    const std::string_view arguments[]{ action, deadline };
    static const ruvia::redis_script script{ persistence::kHubScheduleUpdateScript };
    const auto reply = co_await ruvia::redis(context).eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::utils::redis::throwValue("VPN deadline update", reply);
    }
}

// Even on a dispatch failure the Hub must withdraw suspended routes.
ruvia::task<void> VpnHubService::activateEdge(ruvia::web_worker_context& context, std::string_view nodeId, std::string_view publicKey, std::string_view sessionEpoch) {
    const auto lease = co_await redis(context).get(service::message::edge::sessionKey(nodeId));
    const auto session = lease ? service::edge::session_state::parse(*lease) : std::nullopt;
    if (!session || std::to_string(session->epoch) != sessionEpoch) {
        co_return;
    }
    const auto peers = co_await routes::activateEdgePeers(context, nodeId, publicKey, sessionEpoch);
    std::exception_ptr failure;
    try {
        for (const auto& peerId : peers) {
            co_await edge_config::queueEdgeConfig(context, peerId, {}, sessionEpoch);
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
ruvia::task<wireguard::RuntimeStatus> VpnHubService::reconcile(Context& context, ruvia::stop_token stop) {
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
                    co_await peers::updatePeerHandshakes(context, *handshakes);
                }
            }
        }
        const auto nextReclaimMs = co_await peers::reclaimUnusedPeers(context);
        demand = co_await peers::desktopDemand(db(context), redis(context));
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
            result = co_await peers::applyHub(context, fallback_, stop);
        }
        // Missing configuration has no deadline: a configuration RPC will wake
        // the hub. Only an actual failed application creates a retry deadline.
        const bool retry = hubEnabled_ && result.supported && !result.configured && result.code != "hub_config_missing";
        co_await updateSchedule(context, retry ? "failed" : "complete", nextExpiryMs);
        co_return result;
    });
    co_await edge_config::synchronizeEdgeDemand(context, demand);
    co_return status;
}

template ruvia::task<service::message::vpn::RuntimeStatus> VpnHubService::reconcileStatus(ruvia::context&, ruvia::stop_token);
template ruvia::task<service::message::vpn::RuntimeStatus> VpnHubService::reconcileStatus(ruvia::web_worker_context&, ruvia::stop_token);

} // namespace service::vpn
