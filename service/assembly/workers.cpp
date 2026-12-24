#include "service/assembly/workers.h"

#include <atomic>
#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_ref.h>
#include <ruvia/worker_timer.h>

#include "service/assembly/component_lifecycle.h"
#include "service/common/live/change.port.h"
#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.processor.h"
#include "service/features/collector/collector.runtime.h"
#include "service/features/collector/command/inbox.h"
#include "service/features/collector/state/state.processor.h"
#include "service/features/command/command.runtime.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/configuration/configuration.runtime.h"
#include "service/features/edge/gateway/firmware_cleanup.runtime.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/session/session.runtime.h"
#include "service/features/gb28181/gb28181.runtime.h"
#include "service/features/gb28181/projection/device_projection.h"
#include "service/features/ingest/ingest.processor.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/features/live/live.runtime.h"
#include "service/features/messaging/messaging.runtime.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/features/open_access/access.runtime.h"
#include "service/features/open_access/access_control.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/features/telemetry_flow/fanout.processor.h"
#include "service/features/telemetry_flow/telemetry.runtime.h"
#include "service/features/vpn/vpn.processor.h"
#include "service/features/vpn/vpn.runtime.h"
#include "service/infra/worker/task_group.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::assembly {

namespace {

// 只检测事件循环能否运行，不等待投递、清理或存储操作。
struct WorkerHeartbeat final {
    observability::RuntimeDiagnostics& diagnostics;
    infra::WorkerTaskGroup<> tasks;

    void start(const infra::WorkerLaunch& launch) {
        tasks.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) -> ruvia::task<void> {
            diagnostics.heartbeat(std::chrono::steady_clock::now());
            ready.markReady();
            while (co_await ruvia::sleep_for(context.worker(), observability::RuntimeDiagnostics::kHeartbeatInterval, stop) == ruvia::sleep_status::elapsed) {
                diagnostics.heartbeat(std::chrono::steady_clock::now());
            }
        });
    }

    void stop() noexcept { tasks.stop(); }
};

// 运行根持有 TCP 和 SIP，会话、计时器和 SDK 回调在同一循环停止后才释放。
struct DeviceIntake final {
    const WorkerLinks& links;
    const gb28181::Config& gbConfig;
    gb28181::GbProjectionRuntime& gbProjection;
    infra::WorkerTaskGroup<> tasks;

    void start(const infra::WorkerLaunch& launch) {
        tasks.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) -> ruvia::task<void> {
            const auto loop = context.worker_services().client_registries().capability_registry<DeviceLoop>()->loop;
            const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
            auto& uuid = context.worker_state<common::UuidV7State>();
            collector::CollectorWorker collector(loop, uuid, ruvia::redis(context), identity, *links.routes, *links.commands, *links.snapshots, context.worker_state<telemetry::Buffer>());
            std::optional<gb28181::CollectorRuntime> gb;
            std::exception_ptr failure;
            try {
                if (gbConfig.enabled) {
                    gb.emplace(loop, uuid, gbConfig, identity.index, links.gb, gbProjection);
                    co_await gb->initialize();
                }
                collector.initialize();
                ready.markReady();
                co_await collector.run(stop);
            } catch (...) {
                failure = std::current_exception();
            }
            co_await collector.shutdown();
            if (gb) {
                co_await gb->shutdown();
            }
            if (failure) {
                std::rethrow_exception(failure);
            }
        });
    }

    void stop() noexcept { tasks.stop(); }
};

} // namespace

struct WorkerComponents final {
    ruvia::worker_shutdown_registration shutdownRegistration;
    ruvia::stop_source backgroundStop;

    // The dispatcher ends worker waits before the Web Worker stop hook runs.
    // Cancel business tasks before the dispatcher terminates their waits.
    void worker_stopping() noexcept { backgroundStop.request_stop(); }

    // Published Worker handles also outlive individual requests. All runtimes
    // below are owned by this stable object and borrow their dependencies.
    observability::RuntimeDiagnostics& diagnostics;
    WorkerHeartbeat heartbeat{ diagnostics, {} };
    std::shared_ptr<live::LiveHub> liveHub = std::make_shared<live::LiveHub>();
    std::shared_ptr<auth::AuthSessionCache> authSessionCache = std::make_shared<auth::AuthSessionCache>();
    std::shared_ptr<vpn::VpnHubProcessor> vpnHub;
    live::LiveChangeRuntime liveChanges;
    configuration::ConfigReconciliationRuntime configReconciler;
    messaging::outbox::OutboxRuntime outboxRuntime;
    command::CommandDispatchRuntime commandProcessing;
    access::AccessDeliveryRuntime openDeliveries;
    telemetry::TelemetryRuntime telemetry;
    edge::SessionDispatchRuntime sessionDispatcherRuntime;
    edge::gateway::FirmwareCleanupRuntime firmwareCleanup;
    vpn::VpnHubRuntime vpnHubRuntime;
    gb28181::GbProjectionRuntime gbProjection;
    DeviceIntake intake;
    ComponentLifecycle componentLifecycle{ diagnostics };
    ComponentLifecycle intakeLifecycle{ diagnostics };

    WorkerComponents(const config::WorkerBudget& budget, std::size_t index, const edge::config::Config& edgeConfig, const std::shared_ptr<vpn::VpnHubProcessor>& hub, const gb28181::Config& gbConfig, const WorkerLinks& links, const messaging::outbox::Policy& policy)
        : diagnostics(links.diagnostics->at(index)),
          vpnHub(hub),
          liveChanges(liveHub),
          configReconciler(links.signals->configuration),
          outboxRuntime(diagnostics, *links.outbox, policy),
          telemetry(diagnostics, *links.policies),
          sessionDispatcherRuntime(links.signals->sessions, links.signals->io),
          firmwareCleanup(edgeConfig.firmwareDirectory, links.signals->firmware),
          vpnHubRuntime(*vpnHub), intake{ links, gbConfig, gbProjection, {} } {
        diagnostics.identifyWorker(index);
        diagnostics.setGauge("iot_engine_workers", static_cast<std::int64_t>(budget.count));
        liveHub->setAuthRevoke([cache = authSessionCache](std::string_view kind, std::string_view targetId) {
            cache->applyRevocation(kind, targetId);
        });
    }

    common::ChangePort changePort(ruvia::web_worker_context& context) {
        auto& signals = *intake.links.signals;
        auto& queues = *intake.links.outbox;
        return {
            .publish = [this](std::string_view name, std::string_view ids) {
                if (name == message::vpn::kHubReleaseTopic) {
                    vpnHub->request();
                    return;
                }
                liveChanges.changed(name, ids);
            },
            .configuration = [&signals, owners = context.worker_state<std::shared_ptr<telemetry::WriteDirectory>>(), nodes = context.worker_state<std::shared_ptr<edge::SessionDirectory>>()](std::string_view devices) {
                signals.configuration.request();
                if (!devices.empty()) {
                    owners->invalidate(devices);
                    nodes->configurationChanged(devices);
                }
            },
            .policies = [this](std::string_view topic, std::string_view devices) {
                intake.links.policies->changed(topic, devices);
            },
            .outbox = [&queues] {
                queues.business.signal.request();
                queues.metrics.request();
            },
            .vpnOutbox = [&queues] {
                queues.vpn.signal.request();
                queues.metrics.request();
            },
            .published = [this] {
                outboxRuntime.published();
            },
            .io = [&signals] {
                signals.io.request();
            },
            .reports = [&queues] {
                queues.reportsReady();
            },
            .sessionOpened = [&signals] {
                signals.sessions.requestIfUnarmed();
            },
            .enrollment = [nodes = context.worker_state<std::shared_ptr<edge::SessionDirectory>>()](std::string_view id) {
                nodes->enrollmentChanged(id);
            }
        };
    }
};

Workers createWorkers(
    const config::WorkerBudget& budget,
    const edge::config::Config& edgeConfig,
    const vpn::config::Config& vpnConfig,
    const gb28181::Config& gbConfig,
    const WorkerLinks& links,
    const messaging::outbox::Policy& policy
) {
    Workers owners;
    owners.reserve(budget.count);
    const auto hub = std::make_shared<vpn::VpnHubProcessor>(vpnConfig.hub, vpnConfig.enabled);
    for (std::size_t index = 0; index < budget.count; ++index) {
        owners.push_back(std::make_shared<WorkerComponents>(budget, index, edgeConfig, hub, gbConfig, links, policy));
    }
    return owners;
}

void registerWorkerLifecycle(WorkerComponents& components, ruvia::web_worker_ref worker) {
    auto& lifecycle = components.componentLifecycle;
    lifecycle.addRuntime("heartbeat", components.heartbeat, worker, {});
    lifecycle.addRuntime("live-queries", components.liveChanges, worker, {});
    lifecycle.addRuntime("config-reconciler", components.configReconciler, worker, { "live-queries" });
    lifecycle.addRuntime("firmware-cleanup", components.firmwareCleanup, worker, {});
    lifecycle.addRuntime("outbox", components.outboxRuntime, worker, { "live-queries" });
    lifecycle.addRuntime("command-results", components.commandProcessing, worker, { "outbox" });
    lifecycle.addRuntime("open-access-delivery", components.openDeliveries, worker, { "live-queries" });
    lifecycle.addRuntime("telemetry", components.telemetry, worker, { "outbox", "command-results", "open-access-delivery" });
    lifecycle.addRuntime("edge-dispatcher", components.sessionDispatcherRuntime, worker, { "live-queries", "telemetry" });
    lifecycle.addRuntime("vpn", components.vpnHubRuntime, worker, { "live-queries" });
    lifecycle.addRuntime("gb28181-projector", components.gbProjection, worker, { "live-queries" });
    components.intakeLifecycle.addRuntime("collector", components.intake, worker, {});
}

void prepareWorkers(const Workers& owners, std::span<const ruvia::web_worker_ref> workers, const std::string& instanceId, const message::RedisChannelScope& channels, const WorkerLinks& links) {
    std::vector<std::shared_ptr<live::LocalChanges>> changes(workers.size());
    auto endpoints = std::make_shared<telemetry::LiveEndpoints>();
    endpoints->reserve(workers.size());
    for (std::size_t i = 0; i < workers.size(); ++i) {
        const auto& hub = owners[i]->liveHub;
        endpoints->push_back({ workers[i], hub, hub->trackSubscribers(message::live::channel(channels, message::live::topic::kDeviceRealtime)), hub->trackSubscribers(message::live::channel(channels, message::live::topic::kDeviceHistory)) });
    }
    for (const auto& owner : owners) {
        owner->telemetry.bind(endpoints);
    }
    // 只认领一次启动事件，不留下运行期角色。所有提交的初始化都结束后才开放接入。
    std::atomic_flag loading{};
    std::vector<telemetry::Recovery> recovery(owners.size());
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
                 &changes,
                 &loading,
                 &recovery,
                 &links](ruvia::web_worker_context& context) -> ruvia::task<void> {
                    if (!context.worker().register_shutdown(owner, &WorkerComponents::shutdownRegistration)) {
                        throw std::runtime_error("worker stopped during initialization");
                    }
                    changes[identity.index] = std::make_shared<live::LocalChanges>(context.worker(), owner->liveHub, identity.channels);
                    context.worker_state<ruvia::stop_token>() = owner->backgroundStop.token();
                    context.worker_state<ruvia::web_worker_ref>() = worker;
                    context.worker_state<std::optional<service::common::WorkerIdentity>>().emplace(identity);
                    context.worker_state<std::shared_ptr<service::common::LivePort>>() = owner->liveHub;
                    context.worker_state<telemetry::latest::LiveView>().setInterests(interests);
                    context.worker_state<std::shared_ptr<service::auth::AuthSessionCache>>() = owner->authSessionCache;
                    context.worker_state<std::shared_ptr<service::vpn::VpnHubProcessor>>() = owner->vpnHub;
                    context.worker_state<common::ChangePort>() = owner->changePort(context);
                    if (!loading.test_and_set()) {
                        co_await configuration::reloadRuntimeSnapshot(context);
                        co_await access::session::refresh(context);
                        co_await gb28181::DeviceProjector::resetOnline(context);
                        recovery[identity.index] = co_await telemetry::loadRecovery(ruvia::db(context), *links.policies);
                    }
                }
            );
            if (!submitted.accepted()) {
                throw std::runtime_error("worker rejected initialization");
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
    for (std::size_t i = 0; i < owners.size(); ++i) {
        owners[i]->telemetry.restore(std::move(recovery[i]));
    }
    auto notify = [changes = std::move(changes)](std::string_view topic, std::string_view ids) {
        for (const auto& endpoint : changes) {
            endpoint->notify(topic, ids);
        }
    };
    links.routes->setNotify(notify);
    links.snapshots->setNotify([notify = std::move(notify)] {
        notify(message::live::topic::kRuntimeConfig, {});
    });
}

void startWorkers(const Workers& owners) {
    try {
        for (const auto& owner : owners) {
            owner->componentLifecycle.start();
        }
        // 所有离线状态已经在本地认领，任何接入 Worker 都可以安全地接手。
        for (const auto& owner : owners) {
            owner->intakeLifecycle.start();
        }
    } catch (...) {
        stopWorkers(owners);
        throw;
    }
}

void stopWorkers(const Workers& owners) noexcept {
    for (auto it = owners.rbegin(); it != owners.rend(); ++it) {
        (*it)->intakeLifecycle.stop();
    }
    for (auto it = owners.rbegin(); it != owners.rend(); ++it) {
        (*it)->componentLifecycle.stop();
    }
}

} // namespace service::assembly
