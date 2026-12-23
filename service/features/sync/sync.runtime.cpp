#include "service/features/sync/sync.runtime.h"

#include "service/common/telemetry/telemetry.message.h"
#include "service/features/sync/sync.processor.h"
#include "service/infra/redis/partition_log.h"
#include "service/infra/redis/startup_barrier.h"
#include "service/infra/worker/task_group.h"

namespace service::sync {

void DataSyncRuntime::start(const infra::WorkerLaunch& launch) {
    tasks_.start(launch, [this](ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop, std::size_t) {
        return consumeTelemetry(context, ready, stop);
    });
}

ruvia::task<void> DataSyncRuntime::consumeTelemetry(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    co_await service::infra::initializeOncePerInstance(
        context,
        identity.channels,
        "iot:v3:startup:sync:" + identity.instanceId,
        [](ruvia::web_worker_context& workerContext) {
            return projection::refresh(workerContext);
        }
    );
    co_await infra::redis::consumePartitions(context, message::telemetry::kJournal, "sync", ready, stop, [&context, stop](const auto& messages) {
        return SynchronizationProcessor::synchronize(context, messages, stop);
    });
}

} // namespace service::sync
