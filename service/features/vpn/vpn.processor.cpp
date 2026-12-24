#include "service/features/vpn/vpn.processor.h"

#include <chrono>
#include <exception>
#include <memory>
#include <utility>

#include <ruvia/blocking_pool.h>
#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/model_scalars.h>
#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/vpn/edge_config/edge_config.processor.h"
#include "service/features/vpn/identity/identity.processor.h"
#include "service/features/vpn/peers/peers.processor.h"
#include "service/features/vpn/routes/routes.processor.h"
#include "service/features/vpn/wireguard/wireguard.transport.h"
#include "service/infra/logging/log.h"

namespace service::vpn {

VpnHubProcessor::VpnHubProcessor(wireguard::HubConfig fallback, bool hubEnabled)
    : fallback_(std::move(fallback)), hubEnabled_(hubEnabled) {}

void VpnHubProcessor::request() {
    {
        const std::lock_guard lock(mutex_);
        pending_ = true;
    }
    changes_.request();
}

ruvia::task<void> VpnHubProcessor::maintain(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    infra::WorkSignal::Waiter changes(changes_, context.worker());
    std::optional<Clock::time_point> deadline;
    while (co_await changes.next(stop, deadline)) {
        try {
            const auto status = co_await reconcile(context, stop, {}, true);
            if (status.supported && !status.configured && status.code != "hub_config_missing") {
                LOG_WARN << "VPN reconciliation is incomplete: " << status.code << ' ' << status.message;
            }
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_WARN << "VPN reconciliation failed: " << error.what();
        }
        const std::lock_guard lock(mutex_);
        deadline = deadline_;
    }
}

ruvia::task<bool> VpnHubProcessor::claim(const ruvia::worker_ref& worker, ruvia::stop_source& completion, bool background, ruvia::stop_token stop) {
    const auto until = Clock::now() + std::chrono::seconds(10);
    while (!stop.stop_requested()) {
        ruvia::stop_token released;
        {
            const std::lock_guard lock(mutex_);
            // RPC 也会更新下一截止。只有真实变更或到期才需要再次读取业务状态。
            if (background && !pending_ && (!deadline_ || *deadline_ > Clock::now())) {
                co_return false;
            }
            if (!active_) {
                active_ = &completion;
                pending_ = false;
                deadline_.reset();
                co_return true;
            }
            released = active_->token();
        }
        // 等待方只持有令牌，不借用另一 Worker 的协程或执行器。
        const ruvia::stop_group wait({ stop, released });
        if (co_await ruvia::sleep_until(worker, until, wait.token()) != ruvia::sleep_status::cancelled) {
            break;
        }
    }
    if (background) {
        // 正在执行的 RPC 会在结束时重新唤醒，保留尚未处理的变更。
        co_return false;
    }
    request();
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
ruvia::task<wireguard::RuntimeStatus> VpnHubProcessor::reconcile(Context& context, ruvia::stop_token stop, edge_config::Delivery delivery, bool background) {
    ruvia::stop_source completion;
    if (!co_await claim(context.worker(), completion, background, stop)) {
        co_return wireguard::RuntimeStatus{};
    }

    wireguard::RuntimeStatus result;
    std::optional<Clock::time_point> nextExpiry;
    std::exception_ptr failure;
    try {
        // 读取快照前先占用网络命名空间，避免旧快照覆盖新状态；不占用数据库连接。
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
        nextExpiry = demand.nextExpiry;
        result = co_await peers::applyHub(context, config, fallback_, hubEnabled_, stop);
        co_await edge_config::synchronizeEdgeDemand(context, demand, delivery);
    } catch (...) {
        failure = std::current_exception();
    }

    if (failure || (result.supported && !result.configured && result.code != "hub_config_missing")) {
        const auto retry = Clock::now() + std::chrono::seconds(5);
        if (!nextExpiry || *nextExpiry < Clock::now() || retry < *nextExpiry) {
            nextExpiry = retry;
        }
    }
    {
        const std::lock_guard lock(mutex_);
        active_ = nullptr;
        deadline_ = nextExpiry;
    }
    completion.request_stop();
    if (!background) {
        changes_.request();
    }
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
