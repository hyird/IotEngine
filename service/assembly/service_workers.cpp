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

#include "service/assembly/component_lifecycle.h"
#include "service/assembly/workers.h"
#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/worker/identity.h"
#include "service/features/command/command.runtime.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/configuration/configuration.runtime.h"
#include "service/features/edge/gateway/gateway.runtime.h"
#include "service/features/edge/session/session.runtime.h"
#include "service/features/gb28181/gb28181.runtime.h"
#include "service/features/ingest/ingest.processor.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/features/live/live.runtime.h"
#include "service/features/messaging/messaging.runtime.h"
#include "service/features/open_access/access.runtime.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/features/telemetry_flow/fanout.processor.h"
#include "service/features/telemetry_flow/telemetry.runtime.h"
#include "service/features/vpn/vpn.processor.h"
#include "service/features/vpn/vpn.runtime.h"
#include "service/modules/edge_node/firmware/recovery.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::assembly {

struct ServiceWorkerComponents final {
    ruvia::worker_shutdown_registration shutdownRegistration;
    ruvia::stop_source backgroundStop;

    // The dispatcher ends worker waits before the Web Worker stop hook runs.
    // Cancel business tasks before the dispatcher terminates their waits.
    void worker_stopping() noexcept { backgroundStop.request_stop(); }

    // Published Worker handles also outlive individual requests. All runtimes
    // below are owned by this stable object and borrow their dependencies.
    observability::RuntimeDiagnostics diagnostics;
    std::shared_ptr<live::LiveHub> liveHub = std::make_shared<live::LiveHub>();
    std::shared_ptr<auth::AuthSessionCache> authSessionCache = std::make_shared<auth::AuthSessionCache>();
    std::shared_ptr<vpn::VpnHubProcessor> vpnHub;
    live::LiveChangeRuntime liveChanges;
    messaging::outbox::OutboxRuntime outboxRuntime;
    command::CommandDispatchRuntime commandProcessing;
    access::AccessDeliveryRuntime openDeliveries;
    std::shared_ptr<telemetry::Inbox> inbox = std::make_shared<telemetry::Inbox>();
    telemetry::TelemetryRuntime telemetry{ inbox, diagnostics };
    edge::SessionDispatchRuntime sessionDispatcherRuntime;
    edge::gateway::FirmwareCleanupRuntime firmwareCleanup;
    vpn::VpnHubRuntime vpnHubRuntime;
    configuration::ConfigReconciliationRuntime configReconciler;
    std::optional<gb28181::GbProjectionRuntime> gbProjection;
    ComponentLifecycle componentLifecycle{ diagnostics };

    ServiceWorkerComponents(const config::ProcessConfig& process, const config::WorkerBudget& budget, const std::string& instanceId, std::size_t index, const message::RedisChannelScope& channels, const edge::config::Config& edgeConfig, const vpn::config::Config& vpnConfig, bool enableGb, const messaging::outbox::Policy& policy)
        : vpnHub(std::make_shared<vpn::VpnHubProcessor>(vpnConfig.hub, instanceId, channels, vpnConfig.enabled)),
          liveChanges(budget.collector, liveHub),
          outboxRuntime(diagnostics, budget.collector, process.database, policy),
          openDeliveries(process.allowPrivateOutbound),
          firmwareCleanup(edgeConfig.firmwareDirectory), vpnHubRuntime(*vpnHub) {
        diagnostics.identifyWorker(index);
        diagnostics.setGauge("iot_engine_service_workers", budget.service);
        diagnostics.setGauge("iot_engine_collector_workers", budget.collector);
        liveHub->setAuthRevoke([cache = authSessionCache](std::string_view kind, std::string_view targetId) {
            cache->applyRevocation(kind, targetId);
        });
        if (enableGb) {
            gbProjection.emplace(common::WorkerIdentity{ instanceId, index, budget.service, channels });
        }
    }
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
        owners.push_back(std::make_shared<ServiceWorkerComponents>(process, budget, instanceId, index, channels, edgeConfig, vpnConfig, gbConfig.enabled, policy));
    }
    return owners;
}

void registerServiceWorkerLifecycle(ServiceWorkerComponents& components, ruvia::web_worker_ref worker) {
    auto& lifecycle = components.componentLifecycle;
    lifecycle.addRuntime("live-queries", components.liveChanges, worker, {});
    lifecycle.addRuntime("outbox", components.outboxRuntime, worker, {});
    lifecycle.addRuntime("command-results", components.commandProcessing, worker, { "live-queries" });
    lifecycle.addRuntime("open-access-delivery", components.openDeliveries, worker, { "live-queries" });
    lifecycle.addRuntime("telemetry", components.telemetry, worker, { "live-queries", "outbox", "open-access-delivery" });
    lifecycle.addRuntime("edge-dispatcher", components.sessionDispatcherRuntime, worker, { "live-queries", "telemetry" });
    lifecycle.addRuntime("firmware-cleanup", components.firmwareCleanup, worker, {});
    lifecycle.addRuntime("vpn", components.vpnHubRuntime, worker, { "live-queries" });
    lifecycle.addRuntime("config-reconciler", components.configReconciler, worker, { "live-queries" });
    if (components.gbProjection) {
        lifecycle.addRuntime("gb28181-projector", *components.gbProjection, worker, { "live-queries" });
    }
}

void prepareServiceWorkers(const ServiceWorkers& owners, std::span<const ruvia::web_worker_ref> workers, const std::string& instanceId, const message::RedisChannelScope& channels, const std::filesystem::path& directory, const std::shared_ptr<const telemetry::Router>& router) {
    auto endpoints = std::make_shared<telemetry::LiveEndpoints>();
    endpoints->reserve(workers.size());
    for (std::size_t i = 0; i < workers.size(); ++i) {
        const auto& hub = owners[i]->liveHub;
        endpoints->push_back({ workers[i], hub, hub->trackSubscribers(message::live::channel(channels, message::live::topic::kDeviceRealtime)), hub->trackSubscribers(message::live::channel(channels, message::live::topic::kDeviceHistory)) });
    }
    for (const auto& owner : owners) {
        owner->telemetry.bind(endpoints);
    }
    std::vector<ruvia::root_task<void>> readiness;
    readiness.reserve(workers.size());
    std::exception_ptr failure;
    for (std::size_t index = 0; index < workers.size(); ++index) {
        try {
            auto submitted = workers[index].submit(
                [worker = workers[index],
                 owner = owners[index],
                 interests = endpoints->at(index).devices,
                 identity = common::WorkerIdentity{ instanceId, index, workers.size(), channels },
                 directory,
                 router](ruvia::web_worker_context& context) -> ruvia::task<void> {
                    if (!context.worker().register_shutdown(owner, &ServiceWorkerComponents::shutdownRegistration)) {
                        throw std::runtime_error("service worker stopped during initialization");
                    }
                    context.worker_state<ruvia::stop_token>() = owner->backgroundStop.token();
                    context.worker_state<ruvia::web_worker_ref>() = worker;
                    context.worker_state<std::optional<service::common::WorkerIdentity>>().emplace(identity);
                    context.worker_state<std::shared_ptr<service::common::LivePort>>() = owner->liveHub;
                    context.worker_state<telemetry::latest::LiveView>().setInterests(interests);
                    context.worker_state<std::shared_ptr<service::auth::AuthSessionCache>>() = owner->authSessionCache;
                    context.worker_state<std::shared_ptr<service::vpn::VpnHubProcessor>>() = owner->vpnHub;
                    context.worker_state<std::shared_ptr<const service::telemetry::Router>>() = router;
                    (void)co_await service::edge_node::FirmwareRecovery::recover(context, directory);
                    co_await service::configuration::ConfigurationProcessor::initialize(context);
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

std::shared_ptr<const telemetry::Router> telemetryRouter(const ServiceWorkers& owners) {
    std::vector<std::shared_ptr<telemetry::Inbox>> inboxes;
    inboxes.reserve(owners.size());
    for (const auto& owner : owners) {
        inboxes.push_back(owner->inbox);
    }
    return std::make_shared<const telemetry::Router>(std::move(inboxes));
}

void startServiceWorkers(const ServiceWorkers& owners) {
    if (owners.size() == 1) {
        owners.front()->componentLifecycle.start();
        return;
    }
    std::vector<std::future<void>> pending;
    pending.reserve(owners.size());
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
        } catch (...) {
            if (!failure) {
                failure = std::current_exception();
            }
        }
    }
    if (failure) {
        stopServiceWorkers(owners);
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
        owner->diagnostics.setComponentStatus("collector", state);
    }
}

} // namespace service::assembly
