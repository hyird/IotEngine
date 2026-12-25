#pragma once

#include <chrono>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/vpn.port.h"
#include "service/features/vpn/edge_config/edge_config.processor.h"
#include "service/features/vpn/peers/peers.processor.h"
#include "service/features/vpn/wireguard/wireguard.config.h"
#include "service/features/vpn/wireguard/wireguard.types.h"
#include "service/infra/worker/work_signal.h"

namespace ruvia {
class context;
class web_worker_context;
} // namespace ruvia

namespace service::vpn {

// 每个调用使用触发方的连接池和循环。只在修改同一个内核接口时串行。
class VpnHubProcessor final {
  public:
    VpnHubProcessor(wireguard::HubConfig fallback, bool hubEnabled);

    void request();
    void trackReservation(std::chrono::steady_clock::time_point expiry);
    ruvia::task<void> maintain(ruvia::web_worker_context& context, ruvia::stop_token stop);

    ruvia::task<common::Result<void>> syncEdgeRoutes(ruvia::context& context, const service::message::vpn::EdgeRouteSync& request, ruvia::stop_token stop = {});

    template <typename Context>
    ruvia::task<common::Result<service::message::vpn::RuntimeStatus>> reconcileStatus(Context& context, ruvia::stop_token stop = {});

    ruvia::task<void> notifyEdgeCapability(ruvia::web_worker_context& context, const service::message::vpn::EdgeCapability& request, ruvia::stop_token stop = {});

    ruvia::task<void> notifyEdgeConfigResult(ruvia::web_worker_context& context, const service::message::vpn::EdgeConfigResult& request, ruvia::stop_token stop = {});

  private:
    using Clock = std::chrono::steady_clock;

    struct Claim final {
        ruvia::stop_source completion;
        HubDeadlines deadlines;
        bool refresh{};
    };

    ruvia::task<common::Result<bool>> claim(const ruvia::worker_ref& worker, Claim& turn, bool background, ruvia::stop_token stop);

    ruvia::task<void> activateEdge(ruvia::web_worker_context& context, std::string_view nodeId, std::string_view publicKey, std::string_view sessionEpoch);

    template <typename Context>
    ruvia::task<common::Result<wireguard::RuntimeStatus>> reconcile(Context& context, ruvia::stop_token stop, edge_config::Delivery delivery = {}, bool background = false);

    const wireguard::HubConfig fallback_;
    const bool hubEnabled_;
    infra::WorkSignal changes_{ true };
    std::mutex mutex_;
    ruvia::stop_source* active_{};
    bool pending_{ true };
    HubDeadlines deadlines_;
};

[[nodiscard]] common::VpnControlPort controlPort();

} // namespace service::vpn
