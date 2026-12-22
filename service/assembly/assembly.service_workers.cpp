#include <exception>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_ref.h>

#include "service/assembly/assembly.workers.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/worker/identity.h"
#include "service/features/access/access.runtime.h"
#include "service/features/alert/alert.runtime.h"
#include "service/features/command/command.runtime.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/configuration/configuration.runtime.h"
#include "service/features/edge/edge.runtime.h"
#include "service/features/edge/gateway/gateway.runtime.h"
#include "service/features/edge/projection/projection.runtime.h"
#include "service/features/gb28181/gb28181.runtime.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/features/live/live.runtime.h"
#include "service/features/messaging/messaging.runtime.h"
#include "service/features/observability/observability.runtime.h"
#include "service/features/sync/sync.runtime.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/features/telemetry/telemetry.runtime.h"
#include "service/features/vpn/vpn.processor.h"
#include "service/features/vpn/vpn.runtime.h"
#include "service/modules/edge_node/edge_node.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::assembly {

struct ServiceWorkerComponents final {
    ruvia::worker_shutdown_registration shutdownRegistration;
    ruvia::stop_source backgroundStop;

    // The dispatcher ends worker waits before the Web Worker stop hook runs.
    // Cancel business tasks before the dispatcher terminates their waits.
    void worker_stopping() noexcept { backgroundStop.request_stop(); }

    std::shared_ptr<service::edge::DispatcherRuntime> sessionDispatcherRuntime;
    service::observability::RuntimeDiagnostics observability;
    service::observability::ComponentLifecycle componentLifecycle{ observability };
    std::shared_ptr<service::telemetry::PersistenceRuntime> telemetry;
    std::shared_ptr<service::live::LiveHub> liveHub;
    std::shared_ptr<service::auth::AuthSessionCache> authSessionCache;
    std::shared_ptr<service::live::LiveChangeRuntime> liveChanges;
    std::shared_ptr<service::command::CommandProcessingRuntime> commandProcessing;
    std::shared_ptr<service::access::DeliveryRuntime> openDeliveries;
    std::shared_ptr<service::configuration::Reconciler> configReconciler;
    std::shared_ptr<service::edge::projection::ProjectionRuntime> edgeProjection;
    std::shared_ptr<service::edge::gateway::FirmwareCleanupRuntime> firmwareCleanup;
    // Reconciles desktop VPN sessions, peer reclamation, and (when VPN_HUB_ENABLED)
    // host WireGuard/firewall state.
    std::shared_ptr<service::vpn::VpnHubService> vpnHubService;
    std::shared_ptr<service::vpn::VpnHubRuntime> vpnHubRuntime;
    std::shared_ptr<service::gb28181::GbProjectionRuntime> gbProjection;
    std::shared_ptr<service::alert::AlertRuntime> alerts;
    std::shared_ptr<service::sync::SyncRuntime> dataSync;
    std::shared_ptr<service::messaging::outbox::OutboxRuntime> outboxRuntime;
};

ServiceWorkers createServiceWorkers(
    const config::ProcessConfig& process,
    const config::WorkerBudget& budget,
    const std::string& instanceId,
    const edge::config::Config& edgeConfig,
    const vpn::config::Config& vpnConfig,
    const gb28181::Config& gbConfig,
    const messaging::outbox::Policy& policy
) {
    ServiceWorkers owners;
    owners.reserve(budget.service);
    const message::RedisChannelScope channels{ process.redis.database_ };
    for (std::size_t index = 0; index < budget.service; ++index) {
        auto owner = std::make_shared<ServiceWorkerComponents>();
        owner->observability.identifyWorker(index);
        owner->observability.setGauge("iot_engine_service_workers", budget.service);
        owner->observability.setGauge("iot_engine_collector_workers", budget.collector);
        owner->sessionDispatcherRuntime = std::make_shared<service::edge::DispatcherRuntime>();
        owner->telemetry = std::make_shared<service::telemetry::PersistenceRuntime>();
        owner->liveHub = std::make_shared<service::live::LiveHub>();
        owner->authSessionCache = std::make_shared<service::auth::AuthSessionCache>();
        owner->liveHub->setAuthRevoke(
            [cache = owner->authSessionCache](std::string_view kind, std::string_view targetId) {
                cache->applyRevocation(kind, targetId);
            }
        );
        owner->liveChanges = std::make_shared<service::live::LiveChangeRuntime>(
            budget.collector,
            owner->liveHub
        );
        owner->firmwareCleanup = std::make_shared<service::edge::gateway::FirmwareCleanupRuntime>(
            edgeConfig.firmwareDirectory
        );
        owner->commandProcessing = std::make_shared<service::command::CommandProcessingRuntime>();
        owner->openDeliveries = std::make_shared<service::access::DeliveryRuntime>();
        owner->configReconciler = std::make_shared<service::configuration::Reconciler>();
        owner->edgeProjection = std::make_shared<service::edge::projection::ProjectionRuntime>(
            owner->observability
        );
        owner->vpnHubService = std::make_shared<service::vpn::VpnHubService>(
            vpnConfig.hub,
            instanceId,
            channels,
            vpnConfig.enabled
        );
        owner->vpnHubRuntime = std::make_shared<service::vpn::VpnHubRuntime>(
            *owner->vpnHubService
        );
        owner->gbProjection = gbConfig.enabled
            ? std::make_shared<service::gb28181::GbProjectionRuntime>(
                  common::WorkerIdentity{ instanceId, index, budget.service, channels }
              )
            : nullptr;
        owner->alerts = std::make_shared<service::alert::AlertRuntime>();
        owner->dataSync = std::make_shared<service::sync::SyncRuntime>();
        owner->outboxRuntime = std::make_shared<service::messaging::outbox::OutboxRuntime>(
            owner->observability,
            budget.collector,
            budget.service,
            process.database,
            policy
        );
        owners.push_back(std::move(owner));
    }
    return owners;
}

void registerServiceWorkerLifecycle(ServiceWorkerComponents& components, ruvia::web_worker_ref worker) {
    auto& lifecycle = components.componentLifecycle;
    lifecycle.addRuntime("live-queries", components.liveChanges, worker);
    lifecycle.addRuntime("outbox", components.outboxRuntime, worker);
    lifecycle.addRuntime("telemetry", components.telemetry, worker);
    lifecycle.addRuntime("command-results", components.commandProcessing, worker);
    lifecycle.addRuntime("open-access-delivery", components.openDeliveries, worker);
    lifecycle.addRuntime("edge-dispatcher", components.sessionDispatcherRuntime, worker);
    lifecycle.addRuntime("edge-projector", components.edgeProjection, worker);
    lifecycle.addRuntime("firmware-cleanup", components.firmwareCleanup, worker);
    lifecycle.addRuntime("alerts", components.alerts, worker);
    lifecycle.addRuntime("data-sync", components.dataSync, worker);
    lifecycle.addRuntime("vpn", components.vpnHubRuntime, worker);
    lifecycle.addRuntime("config-reconciler", components.configReconciler, worker);
    if (components.gbProjection) {
        lifecycle.addRuntime("gb28181-projector", components.gbProjection, worker);
    }
}

void prepareServiceWorkers(const ServiceWorkers& owners, std::span<const ruvia::web_worker_ref> workers, const std::string& instanceId, const message::RedisChannelScope& channels, const std::filesystem::path& directory) {
    std::vector<ruvia::root_task<void>> readiness;
    readiness.reserve(workers.size());
    std::exception_ptr failure;
    for (std::size_t index = 0; index < workers.size(); ++index) {
        try {
            auto submitted = workers[index].submit(
                [worker = workers[index],
                 owner = owners[index],
                 identity = common::WorkerIdentity{ instanceId, index, workers.size(), channels },
                 directory](ruvia::web_worker_context& context) -> ruvia::task<void> {
                    if (!context.worker().register_shutdown(owner, &ServiceWorkerComponents::shutdownRegistration)) {
                        throw std::runtime_error("service worker stopped during initialization");
                    }
                    context.worker_state<ruvia::stop_token>() = owner->backgroundStop.token();
                    context.worker_state<ruvia::web_worker_ref>() = worker;
                    context.worker_state<std::optional<service::common::WorkerIdentity>>().emplace(identity);
                    context.worker_state<std::shared_ptr<service::common::LivePort>>() = owner->liveHub;
                    context.worker_state<std::shared_ptr<service::auth::AuthSessionCache>>() = owner->authSessionCache;
                    context.worker_state<std::shared_ptr<service::vpn::VpnHubService>>() = owner->vpnHubService;
                    (void)co_await service::edge_node::EdgeService::recoverFirmwareUploads(context, directory);
                    co_await service::configuration::ConfigurationService::initialize(context);
                    co_await service::telemetry::latest::hydrate(context);
                }
            );
            if (!submitted.accepted()) {
                throw std::runtime_error("service worker rejected initialization");
            }
            readiness.push_back(std::move(submitted).take_value());
        } catch (...) {
            failure = std::current_exception();
            break;
        }
    }
    for (auto& ready : readiness) {
        try {
            std::move(ready).take_value();
        } catch (...) {
            if (!failure) {
                failure = std::current_exception();
            }
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

void startServiceWorkers(const ServiceWorkers& owners) {
    if (owners.size() == 1) {
        owners.front()->componentLifecycle.start();
        return;
    }
    std::vector<std::future<void>> pending;
    pending.reserve(owners.size());
    ServiceWorkers started;
    started.reserve(owners.size());
    std::exception_ptr failure;
    try {
        for (const auto& owner : owners) {
            pending.push_back(std::async(std::launch::async, [owner] {
                owner->componentLifecycle.start();
            }));
        }
    } catch (...) {
        // Even partial admission must join and roll back every started owner.
        failure = std::current_exception();
    }
    for (std::size_t index = 0; index < pending.size(); ++index) {
        try {
            pending[index].get();
            started.push_back(owners[index]);
        } catch (...) {
            if (!failure) {
                failure = std::current_exception();
            }
        }
    }
    if (failure) {
        stopServiceWorkers(started);
        std::rethrow_exception(failure);
    }
}

void stopServiceWorkers(const ServiceWorkers& owners) noexcept {
    for (auto it = owners.rbegin(); it != owners.rend(); ++it) {
        (*it)->componentLifecycle.stop();
    }
}

void setCollectorStatus(const ServiceWorkers& owners, observability::ComponentState state) {
    for (const auto& owner : owners) {
        owner->observability.setComponentStatus("collector", state);
    }
}

} // namespace service::assembly
