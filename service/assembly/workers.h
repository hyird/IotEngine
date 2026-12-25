#pragma once

#include <cstddef>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include <ruvia/event_loop_ref.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/redis_scope.h"
#include "service/config/process.h"
#include "service/features/edge/edge.config.h"
#include "service/features/gb28181/gb28181.config.h"
#include "service/features/messaging/messaging.config.h"
#include "service/features/vpn/vpn.config.h"
#include "service/infra/worker/work_signal.h"

namespace ruvia {
class application;
}

namespace service::collector {
class Commands;
class Directory;
class SnapshotStore;
} // namespace service::collector

namespace service::telemetry {
class Policies;
}

namespace service::messaging::outbox {
struct Queues;
}

namespace service::gb28181 {
class Directory;
}

namespace service::observability {
class RuntimeDiagnostics;
}

namespace service::assembly {

// 设备 TCP 和 SIP 借用 Ruvia 创建的本地循环，不另建线程或执行器。
struct DeviceLoop final {
    ruvia::event_loop_ref loop;

    void close_now() noexcept { loop = {}; }
};

// 由进程持有，目录和命令信箱不拥有连接。
struct WorkerLinks final {
    WorkerLinks(std::size_t count, bool enableGb);
    std::shared_ptr<collector::Directory> routes;
    std::shared_ptr<collector::SnapshotStore> snapshots;
    std::shared_ptr<collector::Commands> commands;
    std::shared_ptr<telemetry::Policies> policies;

    struct Signals final {
        infra::WorkSignal configuration;
        infra::WorkSignal firmware{ true };
        infra::WorkSignal sessions{ true };
        infra::WorkSignal io{ true };
    };

    std::shared_ptr<Signals> signals = std::make_shared<Signals>();
    std::shared_ptr<messaging::outbox::Queues> outbox;
    std::shared_ptr<gb28181::Directory> gb;
    std::shared_ptr<std::vector<observability::RuntimeDiagnostics>> diagnostics;
};

void installWorkerState(ruvia::application& app, const config::ProcessConfig& process, const edge::config::Config& edgeConfig, const vpn::config::Config& vpnConfig, const WorkerLinks& links);

// Only the supervisor visits the owner collection. Each posted operation holds
// its own worker's components and never receives another worker's handle.
struct WorkerComponents;
using Workers = std::vector<std::shared_ptr<WorkerComponents>>;

[[nodiscard]] Workers createWorkers(
    const config::WorkerBudget& budget,
    const edge::config::Config& edgeConfig,
    const vpn::config::Config& vpnConfig,
    const gb28181::Config& gbConfig,
    const WorkerLinks& links,
    const messaging::outbox::Policy& policy
);
void registerWorkerLifecycle(WorkerComponents& components, ruvia::web_worker_ref worker);
void prepareWorkers(const Workers& owners, std::span<const ruvia::web_worker_ref> workers, const std::string& instanceId, const message::RedisChannelScope& channels, const WorkerLinks& links);
void startWorkers(const Workers& owners);
void stopWorkers(const Workers& owners) noexcept;

} // namespace service::assembly
