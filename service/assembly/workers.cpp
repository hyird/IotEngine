#include "service/assembly/workers.h"

#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_ref.h>
#include <ruvia/worker_timer.h>

#include "service/assembly/component_lifecycle.h"
#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.processor.h"
#include "service/features/collector/collector.runtime.h"
#include "service/features/collector/command/inbox.h"
#include "service/features/collector/state/state.processor.h"
#include "service/features/command/command.runtime.h"
#include "service/features/configuration/configuration.runtime.h"
#include "service/features/edge/gateway/firmware_cleanup.runtime.h"
#include "service/features/edge/session/session.runtime.h"
#include "service/features/gb28181/gb28181.runtime.h"
#include "service/features/ingest/ingest.processor.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/features/live/live.runtime.h"
#include "service/features/messaging/messaging.runtime.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/features/open_access/access.runtime.h"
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
                    gb.emplace(loop, uuid, gbConfig, identity.index, links.gb);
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
    std::optional<configuration::ConfigReconciliationRuntime> configReconciler;
    std::optional<messaging::outbox::OutboxRuntime> outboxRuntime;
    std::optional<command::CommandDispatchRuntime> commandProcessing;
    access::AccessDeliveryRuntime openDeliveries;
    telemetry::TelemetryRuntime telemetry{ diagnostics };
    edge::SessionDispatchRuntime sessionDispatcherRuntime;
    std::optional<edge::gateway::FirmwareCleanupRuntime> firmwareCleanup;
    vpn::VpnHubRuntime vpnHubRuntime;
    std::optional<gb28181::GbProjectionRuntime> gbProjection;
    DeviceIntake intake;
    ComponentLifecycle componentLifecycle{ diagnostics };

    WorkerComponents(const config::ProcessConfig& process, const config::WorkerBudget& budget, const std::string& instanceId, std::size_t index, const message::RedisChannelScope& channels, const edge::config::Config& edgeConfig, const vpn::config::Config& vpnConfig, const gb28181::Config& gbConfig, const WorkerLinks& links, const messaging::outbox::Policy& policy)
        : diagnostics(links.diagnostics->at(index)),
          vpnHub(std::make_shared<vpn::VpnHubProcessor>(vpnConfig.hub, instanceId, channels, vpnConfig.enabled)),
          liveChanges(liveHub),
          sessionDispatcherRuntime(index == 0), vpnHubRuntime(*vpnHub), intake{ links, gbConfig, {} } {
        if (index == 0) {
            configReconciler.emplace();
            firmwareCleanup.emplace(edgeConfig.firmwareDirectory, *links.firmware);
            gbProjection.emplace();
            outboxRuntime.emplace(diagnostics, process.database, [this, commands = links.commands](std::string_view name) {
                namespace topic = message::live::topic;
                // 空主题表示重新建立 LISTEN，补读期间可能错过的变化。
                if (name.empty() || name == topic::kDevice || name == topic::kLink || name == topic::kProtocol) {
                    configReconciler->request();
                }
                if (name.empty() || name == topic::kCommand) {
                    commands->notifyDispatch();
                }
                if (name.empty() || name == topic::kEdgeIo) {
                    sessionDispatcherRuntime.requestIo();
                }
            },
                                  policy);
        }
        // 多 Worker 时，命令认领和结果结算不和开放投递争用同一个数据库池。
        if (index == (budget.count > 1 ? 1U : 0U)) {
            commandProcessing.emplace();
        }
        diagnostics.identifyWorker(index);
        diagnostics.setGauge("iot_engine_workers", static_cast<std::int64_t>(budget.count));
        liveHub->setAuthRevoke([cache = authSessionCache](std::string_view kind, std::string_view targetId) {
            cache->applyRevocation(kind, targetId);
        });
    }
};

Workers createWorkers(
    const config::ProcessConfig& process,
    const config::WorkerBudget& budget,
    const std::string& instanceId,
    const edge::config::Config& edgeConfig,
    const vpn::config::Config& vpnConfig,
    const gb28181::Config& gbConfig,
    const WorkerLinks& links,
    const messaging::outbox::Policy& policy
) {
    Workers owners;
    owners.reserve(budget.count);
    const message::RedisChannelScope channels{ process.redis.database_ };
    for (std::size_t index = 0; index < budget.count; ++index) {
        owners.push_back(std::make_shared<WorkerComponents>(process, budget, instanceId, index, channels, edgeConfig, vpnConfig, gbConfig, links, policy));
    }
    return owners;
}

void registerWorkerLifecycle(WorkerComponents& components, ruvia::web_worker_ref worker) {
    auto& lifecycle = components.componentLifecycle;
    lifecycle.addRuntime("heartbeat", components.heartbeat, worker, {});
    lifecycle.addRuntime("live-queries", components.liveChanges, worker, {});
    // 其余 Worker 在监听 Worker 完整启动后才启动，无需本地投递调度器。
    const auto* notifications = components.outboxRuntime ? messaging::outbox::OutboxRuntime::kName : "live-queries";
    if (components.outboxRuntime) {
        lifecycle.addRuntime(notifications, *components.outboxRuntime, worker, { "live-queries" });
        lifecycle.addRuntime("config-reconciler", *components.configReconciler, worker, { notifications });
        lifecycle.addRuntime("firmware-cleanup", *components.firmwareCleanup, worker, { notifications });
    }
    if (components.commandProcessing) {
        lifecycle.addRuntime("command-results", *components.commandProcessing, worker, { notifications });
    }
    lifecycle.addRuntime("open-access-delivery", components.openDeliveries, worker, { "live-queries" });
    lifecycle.addRuntime("telemetry", components.telemetry, worker, { notifications, "open-access-delivery" });
    lifecycle.addRuntime("edge-dispatcher", components.sessionDispatcherRuntime, worker, { "live-queries", "telemetry" });
    lifecycle.addRuntime("vpn", components.vpnHubRuntime, worker, { "live-queries" });
    std::vector<std::string> dependencies{ "telemetry" };
    if (components.gbProjection) {
        lifecycle.addRuntime("gb28181-projector", *components.gbProjection, worker, { "live-queries" });
        dependencies.emplace_back("gb28181-projector");
        dependencies.emplace_back("config-reconciler");
    }
    lifecycle.addRuntime("collector", components.intake, worker, std::move(dependencies));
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
                 &changes](ruvia::web_worker_context& context) -> ruvia::task<void> {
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
                    co_return;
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
    // 先启动持有监听会话的 Worker，完成一次配置投影，再启动其余消费者。
    try {
        for (const auto& owner : owners) {
            owner->componentLifecycle.start();
        }
    } catch (...) {
        stopWorkers(owners);
        throw;
    }
}

void stopWorkers(const Workers& owners) noexcept {
    for (auto it = owners.rbegin(); it != owners.rend(); ++it) {
        (*it)->componentLifecycle.stop();
    }
}

} // namespace service::assembly
