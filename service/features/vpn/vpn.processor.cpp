#include "service/features/vpn/vpn.processor.h"

#include <algorithm>
#include <chrono>
#include <exception>
#include <memory>
#include <stdexcept>
#include <system_error>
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

void VpnHubProcessor::trackReservation(Clock::time_point expiry) {
    {
        const std::lock_guard lock(mutex_);
        const auto previous = deadlines_.next();
        deadlines_.reservationAt = std::min(deadlines_.reservationAt, expiry);
        if (active_ || pending_ || previous <= expiry) {
            return;
        }
    }
    // 唤醒仅为前移本地截止，不把预留当成已激活的配置。
    changes_.request();
}

ruvia::task<void> VpnHubProcessor::maintain(ruvia::web_worker_context& context, ruvia::stop_token stop) {
    infra::WorkSignal::Waiter changes(changes_, context.worker());
    std::optional<Clock::time_point> deadline;
    while (co_await changes.next(stop, deadline)) {
        try {
            const auto status = co_await reconcile(context, stop, {}, true);
            if (!status) {
                if (stop.stop_requested()) {
                    break;
                }
                LOG_WARN << "VPN reconciliation failed: " << status.error().message;
            } else if (status->supported && !status->configured && status->code != "hub_config_missing") {
                LOG_WARN << "VPN reconciliation is incomplete: " << status->code << ' ' << status->message;
            }
        } catch (const std::exception& error) {
            if (stop.stop_requested()) {
                break;
            }
            LOG_WARN << "VPN reconciliation failed: " << error.what();
        }
        const std::lock_guard lock(mutex_);
        const auto next = deadlines_.next();
        deadline = next == Clock::time_point::max() ? std::nullopt : std::optional{ next };
    }
}

ruvia::task<common::Result<bool>> VpnHubProcessor::claim(const ruvia::worker_ref& worker, Claim& turn, bool background, ruvia::stop_token stop) {
    const auto until = Clock::now() + std::chrono::seconds(10);
    while (!stop.stop_requested()) {
        ruvia::stop_token released;
        {
            const std::lock_guard lock(mutex_);
            // RPC 也会更新下一截止。只有真实变更或到期才需要再次读取业务状态。
            if (background && !pending_ && deadlines_.next() > Clock::now()) {
                co_return false;
            }
            if (!active_) {
                active_ = &turn.completion;
                turn.refresh = !background || pending_;
                pending_ = false;
                turn.deadlines = std::exchange(deadlines_, {});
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
    co_return service::common::err(21005, "VPN Hub reconciliation unavailable", 503);
}

ruvia::task<common::Result<void>> VpnHubProcessor::syncEdgeRoutes(ruvia::context& context, const service::message::vpn::EdgeRouteSync& request, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        co_return service::common::err(service::common::kServiceUnavailableErrorCode, "VPN background operation cancelled", 503);
    }
    if (!ruvia::uuid::try_parse(request.peerId) ||
        !ruvia::uuid::try_parse(request.networkId) ||
        !ruvia::uuid::try_parse(request.edgeNodeId) ||
        !ruvia::uuid::try_parse(request.actorId)) {
        co_return service::common::err(10002, "VPN 路由同步请求无效", 400);
    }
    co_return co_await routes::syncEdgeRoutes(context, request);
}

template <typename Context>
ruvia::task<common::Result<service::message::vpn::RuntimeStatus>> VpnHubProcessor::reconcileStatus(Context& context, ruvia::stop_token stop) {
    // Even if the request was cancelled just after commit, claim() hands
    // the outstanding change to the local waiter instead of dropping it.
    const auto result = co_await reconcile(context, stop);
    if (!result) {
        co_return service::common::err(result.error());
    }
    if (result->supported && !result->configured && result->code != "hub_config_missing") {
        co_return service::common::err(21005, "VPN Hub reconciliation failed: " + result->message, 503);
    }
    service::message::vpn::RuntimeStatus status;
    status.set<"platformSupported">(result->supported);
    status.set<"configured">(result->configured);
    status.set<"code">(result->code);
    status.set<"message">(result->message);
    status.set<"runtimePeerCount">(static_cast<std::int64_t>(result->peerCount));
    co_return status;
}

ruvia::task<void> VpnHubProcessor::notifyEdgeCapability(ruvia::web_worker_context& context, const service::message::vpn::EdgeCapability& request, ruvia::stop_token stop) {
    if (stop.stop_requested()) {
        throw std::system_error(std::make_error_code(std::errc::operation_canceled), "VPN background operation cancelled");
    }
    if (!ruvia::uuid::try_parse(request.get<"nodeId">().view()) ||
        !service::common::wireguard::validManagedKey(request.get<"publicKey">().view())) {
        throw std::invalid_argument("VPN Edge 能力通知无效");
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
        throw std::system_error(std::make_error_code(std::errc::operation_canceled), "VPN background operation cancelled");
    }
    if (!ruvia::uuid::try_parse(request.get<"peerId">().view())) {
        throw std::invalid_argument("VPN Edge 配置结果无效");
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
        if (!status) {
            throw std::runtime_error(status.error().message);
        }
        if (status->supported && !status->configured && status->code != "hub_config_missing") {
            LOG_WARN << "VPN Hub reconciliation after edge capability of node " << nodeId
                     << " is incomplete: " << status->code << ' ' << status->message;
        }
    }
}

template <typename Context>
ruvia::task<common::Result<wireguard::RuntimeStatus>> VpnHubProcessor::reconcile(Context& context, ruvia::stop_token stop, edge_config::Delivery delivery, bool background) {
    Claim turn;
    const auto claimed = co_await claim(context.worker(), turn, background, stop);
    if (!claimed) {
        co_return common::err(claimed.error());
    }
    if (!*claimed) {
        co_return wireguard::RuntimeStatus{};
    }

    wireguard::RuntimeStatus result;
    std::optional<common::DomainError> domainFailure;
    std::exception_ptr failure;
    try {
        bool shouldRun = turn.refresh;
        if (!shouldRun) {
            const auto needed = co_await peers::needsReconciliation(context, turn.deadlines);
            if (!needed) {
                domainFailure = needed.error();
            } else {
                shouldRun = *needed;
            }
        }
        if (!domainFailure && shouldRun) {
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
            auto demand = co_await peers::reclaimUnusedPeers(context);
            if (!demand) {
                domainFailure = std::move(demand.error());
            } else {
                turn.deadlines = std::move(demand->deadlines);
                result = co_await peers::applyHub(context, config, fallback_, hubEnabled_, stop);
                co_await edge_config::synchronizeEdgeDemand(context, *demand, delivery);
            }
        }
    } catch (...) {
        failure = std::current_exception();
    }

    const bool failed = static_cast<bool>(failure) || domainFailure.has_value();
    if (failed || (result.supported && !result.configured && result.code != "hub_config_missing")) {
        const auto now = Clock::now();
        if (turn.deadlines.next() <= now || failed) {
            // 复核失败可能已取走部分租约。退避后从持久状态恢复，不循环消费过期截止。
            turn.deadlines = {};
        }
        turn.deadlines.reconcileAt = std::min(turn.deadlines.reconcileAt, now + std::chrono::seconds(5));
    }
    {
        const std::lock_guard lock(mutex_);
        active_ = nullptr;
        // 读取快照期间另一 Worker 可能刚刚提交了更早到期的预留。
        turn.deadlines.reservationAt = std::min(turn.deadlines.reservationAt, deadlines_.reservationAt);
        deadlines_ = std::move(turn.deadlines);
    }
    turn.completion.request_stop();
    if (!background) {
        changes_.request();
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
    if (domainFailure) {
        co_return common::err(std::move(*domainFailure));
    }
    co_return result;
}

template ruvia::task<common::Result<service::message::vpn::RuntimeStatus>> VpnHubProcessor::reconcileStatus(ruvia::context&, ruvia::stop_token);
template ruvia::task<common::Result<service::message::vpn::RuntimeStatus>> VpnHubProcessor::reconcileStatus(ruvia::web_worker_context&, ruvia::stop_token);

namespace {

template <typename T>
ruvia::task<common::Result<T>> unavailableVpnHub() {
    co_return common::err(common::kServiceUnavailableErrorCode, "VPN hub service is not initialized", 503);
}

} // namespace

common::VpnControlPort controlPort() {
    return common::VpnControlPort{
        .trackReservation = [](ruvia::context& c, auto expiry) {
            if (const auto& hub = c.worker_state<std::shared_ptr<VpnHubProcessor>>(); hub) {
                hub->trackReservation(expiry);
            } else {
                LOG_WARN << "VPN hub service is not initialized";
            }
        },
        .syncEdgeRoutes = [](ruvia::context& c, const message::vpn::EdgeRouteSync& req) {
            const auto& hub = c.worker_state<std::shared_ptr<VpnHubProcessor>>();
            if (!hub) {
                return unavailableVpnHub<void>();
            }
            return hub->syncEdgeRoutes(c, req, c.stop_token());
        },
        .reconcile = [](ruvia::context& c) {
            const auto& hub = c.worker_state<std::shared_ptr<VpnHubProcessor>>();
            if (!hub) {
                return unavailableVpnHub<service::message::vpn::RuntimeStatus>();
            }
            return hub->reconcileStatus(c, c.stop_token());
        },
        .reconcileFromWorker = [](ruvia::web_worker_context& c) {
            const auto& hub = c.worker_state<std::shared_ptr<VpnHubProcessor>>();
            if (!hub) {
                return unavailableVpnHub<service::message::vpn::RuntimeStatus>();
            }
            return hub->reconcileStatus(c, c.stop_token());
        },
        .notifyEdgeCapability = [](ruvia::web_worker_context& c, const message::vpn::EdgeCapability& req) {
            const auto& hub = c.worker_state<std::shared_ptr<VpnHubProcessor>>();
            if (!hub) {
                throw std::runtime_error("VPN hub service is not initialized");
            }
            return hub->notifyEdgeCapability(c, req, c.stop_token());
        },
        .notifyEdgeConfigResult = [](ruvia::web_worker_context& c, const message::vpn::EdgeConfigResult& req) {
            const auto& hub = c.worker_state<std::shared_ptr<VpnHubProcessor>>();
            if (!hub) {
                throw std::runtime_error("VPN hub service is not initialized");
            }
            return hub->notifyEdgeConfigResult(c, req, c.stop_token());
        },
    };
}

} // namespace service::vpn
