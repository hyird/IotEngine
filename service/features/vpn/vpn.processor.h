#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/common/messaging/redis_scope.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/vpn.port.h"
#include "service/features/vpn/edge_config/edge_config.processor.h"
#include "service/features/vpn/wireguard/wireguard.config.h"
#include "service/features/vpn/wireguard/wireguard.types.h"

namespace ruvia {
class context;
class web_worker_context;
} // namespace ruvia

namespace service::vpn {

// Hub business operations are independent of the worker task driving deadlines.
class VpnHubProcessor final {
  public:
    VpnHubProcessor(wireguard::HubConfig fallback, std::string instanceId, service::message::RedisChannelScope channels, bool hubEnabled = true);

    [[nodiscard]] std::string scheduleChannel() const;

    ruvia::task<void> initialize(ruvia::web_worker_context& context);

    ruvia::task<void> scheduleImmediate(ruvia::web_worker_context& context);

    ruvia::task<std::optional<std::chrono::milliseconds>> nextDeadline(ruvia::web_worker_context& context);

    ruvia::task<void> executeDue(ruvia::web_worker_context& context, ruvia::stop_token stop);

    ruvia::task<void> queueEdgeConfig(ruvia::context& context, std::string_view peerId, std::string_view actorId, ruvia::stop_token stop = {});

    ruvia::task<void> syncEdgeRoutes(ruvia::context& context, const service::message::vpn::EdgeRouteSync& request, ruvia::stop_token stop = {});

    template <typename Context>
    ruvia::task<service::message::vpn::RuntimeStatus> reconcileStatus(Context& context, ruvia::stop_token stop = {});

    ruvia::task<void> notifyEdgeCapability(ruvia::web_worker_context& context, const service::message::vpn::EdgeCapability& request, ruvia::stop_token stop = {});

    ruvia::task<void> notifyEdgeConfigResult(ruvia::web_worker_context& context, const service::message::vpn::EdgeConfigResult& request, ruvia::stop_token stop = {});

  private:
    template <typename Context>
    ruvia::task<void> updateSchedule(Context& context, std::string_view action, std::string_view owner = {}, std::optional<std::int64_t> desktop = std::nullopt, bool requireOwnership = false);

    template <typename Context>
    ruvia::task<std::string> claim(Context& context, bool dueOnly, ruvia::stop_token stop);

    ruvia::task<void> activateEdge(ruvia::web_worker_context& context, std::string_view nodeId, std::string_view publicKey, std::string_view sessionEpoch);

    template <typename Context>
    ruvia::task<wireguard::RuntimeStatus> reconcile(Context& context, ruvia::stop_token stop, edge_config::Delivery delivery = {}, bool dueOnly = false);

    const wireguard::HubConfig fallback_;
    const std::string instanceId_;
    const service::message::RedisChannelScope channels_;
    const bool hubEnabled_{ true };
};

[[nodiscard]] common::VpnControlPort controlPort();

} // namespace service::vpn
