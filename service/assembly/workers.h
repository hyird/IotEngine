#pragma once

#include <cstddef>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include <ruvia/blocking_pool.h>
#include <ruvia/event_loop_ref.h>
#include <ruvia/redis_config.h>
#include <ruvia/stop_token.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_pool.h>

#include "service/common/messaging/redis_scope.h"
#include "service/config/process.h"
#include "service/features/edge/edge.config.h"
#include "service/features/gb28181/gb28181.config.h"
#include "service/features/ingest/ingest.processor.h"
#include "service/features/messaging/messaging.config.h"
#include "service/features/observability/observability.types.h"
#include "service/features/vpn/vpn.config.h"

namespace ruvia {
class application;
}

namespace service::assembly {

void installWorkerState(ruvia::application& app, const config::ProcessConfig& process, const edge::config::Config& edgeConfig);

// Only the supervisor visits the owner collection. Each posted operation holds
// its own worker's components and never receives another worker's handle.
struct ServiceWorkerComponents;
using ServiceWorkers = std::vector<std::shared_ptr<ServiceWorkerComponents>>;

[[nodiscard]] ServiceWorkers createServiceWorkers(
    const config::ProcessConfig& process,
    const config::WorkerBudget& budget,
    const std::string& instanceId,
    const edge::config::Config& edgeConfig,
    const vpn::config::Config& vpnConfig,
    const gb28181::Config& gbConfig,
    const messaging::outbox::Policy& policy
);
void registerServiceWorkerLifecycle(ServiceWorkerComponents& components, ruvia::web_worker_ref worker);
void prepareServiceWorkers(const ServiceWorkers& owners, std::span<const ruvia::web_worker_ref> workers, const std::string& instanceId, const message::RedisChannelScope& channels, const std::filesystem::path& directory, const std::shared_ptr<const telemetry::Router>& router);
// 所有 Service Worker 的遥测信箱；采集端和 Edge 会话按设备归属投递。
[[nodiscard]] std::shared_ptr<const telemetry::Router> telemetryRouter(const ServiceWorkers& owners);
void startServiceWorkers(const ServiceWorkers& owners);
void stopServiceWorkers(const ServiceWorkers& owners) noexcept;
void setCollectorStatus(const ServiceWorkers& owners, observability::ComponentState state);

// The supervisor holds only control handles. Each admitted task owns its
// Collector and shuts it down on the same loop without a second queue admission.
class CollectorWorkers final {
  public:
    ~CollectorWorkers() { stop(); }

    void start(ruvia::redis_config redis, std::size_t count, const gb28181::Config& gbConfig, const std::string& instance, std::shared_ptr<const telemetry::Router> router);
    void stop() noexcept;

  private:
    struct CollectorTask {
        std::unique_ptr<ruvia::stop_source> stop;
        ruvia::root_task<void> completion;
    };

    std::optional<ruvia::blocking_pool> hostLookups_;
    std::unique_ptr<ruvia::worker_pool> pool_;
    std::vector<CollectorTask> tasks_;
};

} // namespace service::assembly
