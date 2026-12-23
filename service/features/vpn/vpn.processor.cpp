#include "service/features/vpn/vpn.processor.h"

#include <algorithm>
#include <exception>
#include <memory>
#include <utility>

#include <ruvia/blocking_pool.h>
#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/model_scalars.h>
#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/vpn/edge_config/edge_config.processor.h"
#include "service/features/vpn/identity/identity.processor.h"
#include "service/features/vpn/peers/peers.processor.h"
#include "service/features/vpn/routes/routes.processor.h"
#include "service/features/vpn/vpn.entity.h"
#include "service/features/vpn/wireguard/wireguard.transport.h"
#include "service/infra/logging/log.h"
#include "service/infra/redis/commands.h"
#include "service/infra/redis/streams.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/infra/worker/wake.h"

namespace service::vpn {

// Live claims and deadlines survive takeover; only startup deduplication is instance-local.
constexpr std::string_view kHubScheduleKey{ "iot:vpn:hub:schedule:v2" };

VpnHubProcessor::VpnHubProcessor(wireguard::HubConfig fallback, std::string instanceId, service::message::RedisChannelScope channels, bool hubEnabled)
    : fallback_(std::move(fallback)), instanceId_(std::move(instanceId)), channels_(channels), hubEnabled_(hubEnabled) {}

std::string VpnHubProcessor::scheduleChannel() const {
    return channels_.name({ "vpn:hub:schedule:changed" });
}

ruvia::task<void> VpnHubProcessor::initialize(ruvia::web_worker_context& context) {
    return updateSchedule(context, "initialize");
}

ruvia::task<void> VpnHubProcessor::scheduleImmediate(ruvia::web_worker_context& context) {
    return updateSchedule(context, "trigger");
}

ruvia::task<std::optional<std::chrono::milliseconds>> VpnHubProcessor::nextDeadline(ruvia::web_worker_context& context) {
    const std::string_view keys[]{ kHubScheduleKey };
    static const ruvia::redis_script script{ persistence::kHubScheduleReadScript };
    const auto reply = co_await ruvia::redis(context).eval_script(script, keys);
    if (reply.kind() != ruvia::redis_value::kind_type::array || reply.array().size() != 2 ||
        reply.array()[0].kind() != ruvia::redis_value::kind_type::integer ||
        reply.array()[1].kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("VPN deadline", reply);
    }
    const persistence::DeadlineSnapshot snapshot{ reply.array()[0].integer(), reply.array()[1].integer() };
    if (snapshot.deadlineMs == 0) {
        co_return std::nullopt;
    }
    // 等待时长必须为正，已到期的期限立即重新认领。
    co_return std::chrono::milliseconds(std::max(std::int64_t{ 1 }, snapshot.deadlineMs - snapshot.redisNowMs));
}

ruvia::task<void> VpnHubProcessor::executeDue(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        co_return;
    }
    const auto status = co_await reconcile(context, stop, {}, true);
    if (status.supported && !status.configured && status.code != "hub_config_missing") {
        LOG_WARN << "VPN reconciliation is incomplete: " << status.code << ' ' << status.message;
    }
}

template <typename Context>
ruvia::task<std::string> VpnHubProcessor::claim(Context& context, bool dueOnly, ruvia::stop_token stop) {
    const auto channel = scheduleChannel();
    const std::string_view keys[]{ kHubScheduleKey, channel };
    auto owner = service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>());
    static const ruvia::redis_script script{ persistence::kHubScheduleClaimScript };
    std::optional<service::infra::WakeLatch> wake;
    std::shared_ptr<service::common::LivePort::Watcher> watcher;
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!stop.stop_requested()) {
        const std::string_view arguments[]{ owner, dueOnly ? "due" : watcher ? "waiting"
                                                                             : "direct" };
        const auto reply = co_await ruvia::redis(context).with_options({ .stop_token_ = stop }).eval_script(script, keys, arguments);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            service::infra::redis::throwReplyError("VPN deadline claim", reply);
        }
        if (reply.integer() == 1) {
            co_return owner;
        }
        if (reply.integer() == 0) {
            co_return std::string{};
        }
        if (!watcher) {
            // Only contending RPCs subscribe. Register before rechecking the
            // claim so a release between the first attempt and watch is seen.
            wake.emplace(context.worker());
            const auto& hub = context.template worker_state<std::shared_ptr<service::common::LivePort>>();
            watcher = hub->watch({ channel }, [&wake](std::string_view, std::string_view) {
                wake->notify();
            },
                                 [&wake](bool ready) {
                                     if (ready) {
                                         wake->notify();
                                     }
                                 });
            continue;
        }
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(until - std::chrono::steady_clock::now());
        if (remaining.count() <= 0) {
            break;
        }
        const auto wait = std::min(remaining, std::chrono::milliseconds(-reply.integer()));
        const auto status = co_await wake->wait({ .timeout_ = wait, .stop_token_ = stop });
        if (status != ruvia::wait_status::value && status != ruvia::wait_status::timed_out) {
            break;
        }
    }
    service::common::fail(21005, "VPN Hub reconciliation unavailable", 503);
}

ruvia::task<void> VpnHubProcessor::queueEdgeConfig(ruvia::context& context, std::string_view peerId, std::string_view actorId, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "VPN background operation cancelled", 503);
    }
    if (!ruvia::uuid::try_parse(peerId) || !ruvia::uuid::try_parse(actorId)) {
        service::common::fail(10002, "VPN Edge 配置请求无效", 400);
    }
    const auto result = co_await reconcile(context, stop, { .peerId = peerId, .actorId = actorId });
    if (result.supported && !result.configured && result.code != "hub_config_missing") {
        service::common::fail(21005, "VPN Hub reconciliation failed: " + result.message, 503);
    }
}

ruvia::task<void> VpnHubProcessor::syncEdgeRoutes(ruvia::context& context, const service::message::vpn::EdgeRouteSync& request, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "VPN background operation cancelled", 503);
    }
    if (!ruvia::uuid::try_parse(request.get<"peerId">().view()) ||
        !ruvia::uuid::try_parse(request.get<"networkId">().view()) ||
        !ruvia::uuid::try_parse(request.get<"edgeNodeId">().view()) ||
        !ruvia::uuid::try_parse(request.get<"actorId">().view())) {
        service::common::fail(10002, "VPN 路由同步请求无效", 400);
    }
    co_await routes::syncEdgeRoutes(context, request);
}

template <typename Context>
ruvia::task<service::message::vpn::RuntimeStatus> VpnHubProcessor::reconcileStatus(Context& context, ruvia::stop_token stop) {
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

ruvia::task<void> VpnHubProcessor::notifyEdgeCapability(ruvia::web_worker_context& context, const service::message::vpn::EdgeCapability& request, ruvia::stop_token stop) {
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

ruvia::task<void> VpnHubProcessor::notifyEdgeConfigResult(ruvia::web_worker_context& context, const service::message::vpn::EdgeConfigResult& request, ruvia::stop_token stop) {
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
ruvia::task<void> VpnHubProcessor::updateSchedule(Context& context, std::string_view action, std::string_view owner, std::optional<std::int64_t> desktop, bool requireOwnership) {
    const auto startup = action == "initialize" ? "iot:vpn:hub:startup:" + instanceId_ : std::string{};
    const auto channel = scheduleChannel();
    const auto deadline = desktop ? std::to_string(*desktop) : std::string{};
    const std::string_view keys[]{ kHubScheduleKey, channel, startup };
    const std::string_view arguments[]{ action, owner, deadline };
    static const ruvia::redis_script script{ persistence::kHubScheduleUpdateScript };
    const auto reply = co_await ruvia::redis(context).eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer) {
        service::infra::redis::throwReplyError("VPN deadline update", reply);
    }
    // An expired background task simply resumes watching its successor.
    // An RPC, on the other hand, cannot acknowledge another owner's work.
    if (requireOwnership && reply.integer() != 1) {
        service::common::fail(21005, "VPN Hub reconciliation claim expired", 503);
    }
}

// Even on a dispatch failure the Hub must withdraw suspended routes.
ruvia::task<void> VpnHubProcessor::activateEdge(ruvia::web_worker_context& context, std::string_view nodeId, std::string_view publicKey, std::string_view sessionEpoch) {
    const auto lease = co_await redis(context).get(service::message::edge::sessionKey(nodeId));
    const auto session = lease ? service::edge::session_state::parse(*lease) : std::nullopt;
    if (!session || std::to_string(session->epoch) != sessionEpoch) {
        co_return;
    }
    const auto peers = co_await routes::activateEdgePeers(context, nodeId, publicKey, sessionEpoch);
    if (!peers.empty()) {
        const auto status = co_await reconcile(context, context.stop_token(), { .activated = peers, .sessionEpoch = sessionEpoch });
        if (status.supported && !status.configured && status.code != "hub_config_missing") {
            LOG_WARN << "VPN Hub reconciliation after edge capability of node " << nodeId
                     << " is incomplete: " << status.code << ' ' << status.message;
        }
    }
}

template <typename Context>
ruvia::task<wireguard::RuntimeStatus> VpnHubProcessor::reconcile(Context& context, ruvia::stop_token stop, edge_config::Delivery delivery, bool dueOnly) {
    const auto owner = co_await claim(context, dueOnly, stop);
    if (owner.empty()) {
        co_return wireguard::RuntimeStatus{};
    }

    wireguard::RuntimeStatus result;
    std::optional<std::int64_t> nextExpiry;
    std::exception_ptr failure;
    try {
        // Take the namespace reservation before reading the snapshot. If an
        // expired process resumes after a new writer, it cannot install an
        // older snapshot. No database connection is pinned across actions.
        const wireguard::KernelReservation reservation;
        std::optional<wireguard::HubConfig> config;
        if (hubEnabled_) {
            config = co_await VpnHubKeyStore::loadOrInitialize(context, fallback_);
        }
        if (config) {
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
        const auto demand = co_await peers::reclaimUnusedPeers(context);
        nextExpiry = demand.nextExpiryMs;
        result = co_await peers::applyHub(context, config, fallback_, hubEnabled_, stop);
        co_await edge_config::synchronizeEdgeDemand(context, demand, delivery);
    } catch (...) {
        failure = std::current_exception();
    }

    // Keep the recovery lease until *all* actions are committed and dispatched.
    const bool retry = failure || (result.supported && !result.configured && result.code != "hub_config_missing");
    co_await updateSchedule(context, retry ? "failed" : "complete", owner, nextExpiry, !dueOnly);
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_return result;
}

template ruvia::task<service::message::vpn::RuntimeStatus> VpnHubProcessor::reconcileStatus(ruvia::context&, ruvia::stop_token);
template ruvia::task<service::message::vpn::RuntimeStatus> VpnHubProcessor::reconcileStatus(ruvia::web_worker_context&, ruvia::stop_token);

namespace {

template <typename Context>
VpnHubProcessor& requireVpnHub(Context& context) {
    const auto& hub = context.template worker_state<std::shared_ptr<VpnHubProcessor>>();
    if (!hub) {
        common::fail(common::kServiceUnavailableErrorCode, "VPN hub service is not initialized", 503);
    }
    return *hub;
}

} // namespace

common::VpnControlPort controlPort() {
    return common::VpnControlPort{
        .queueEdgeConfig = [](ruvia::context& c, std::string_view peerId, std::string_view actorId) {
            return requireVpnHub(c).queueEdgeConfig(c, peerId, actorId, c.stop_token());
        },
        .syncEdgeRoutes = [](ruvia::context& c, const message::vpn::EdgeRouteSync& req) {
            return requireVpnHub(c).syncEdgeRoutes(c, req, c.stop_token());
        },
        .reconcile = [](ruvia::context& c) {
            return requireVpnHub(c).reconcileStatus(c, c.stop_token());
        },
        .reconcileFromWorker = [](ruvia::web_worker_context& c) {
            return requireVpnHub(c).reconcileStatus(c, c.stop_token());
        },
        .notifyEdgeCapability = [](ruvia::web_worker_context& c, const message::vpn::EdgeCapability& req) {
            return requireVpnHub(c).notifyEdgeCapability(c, req, c.stop_token());
        },
        .notifyEdgeConfigResult = [](ruvia::web_worker_context& c, const message::vpn::EdgeConfigResult& req) {
            return requireVpnHub(c).notifyEdgeConfigResult(c, req, c.stop_token());
        },
    };
}

} // namespace service::vpn
