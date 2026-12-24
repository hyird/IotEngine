#pragma once

#include <memory>

#include <ruvia/event_loop_ref.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.processor.h"
#include "service/features/collector/command/inbox.h"
#include "service/features/collector/scheduling/scheduling.runtime.h"
#include "service/features/collector/session/session.runtime.h"
#include "service/features/collector/state/state.processor.h"
#include "service/features/collector/tcp/tcp.transport.h"
#include "service/infra/worker/wake.h"

namespace service::collector {

// 接入 Worker 上的直连协议与传输，不拥有线程或客户端池。
class CollectorWorker final {
  public:
    CollectorWorker(ruvia::event_loop_ref loop, common::UuidV7State& uuidState, ruvia::redis_executor redis, const common::WorkerIdentity& identity, Directory& directory, Commands& commands, SnapshotStore& snapshots, telemetry::Buffer& buffer);
    CollectorWorker(const CollectorWorker&) = delete;
    CollectorWorker& operator=(const CollectorWorker&) = delete;

    void initialize();
    [[nodiscard]] ruvia::task<void> run(ruvia::stop_token stop);
    [[nodiscard]] ruvia::task<void> shutdown();

  private:
    const common::WorkerIdentity& identity_;
    Directory& directory_;
    Commands& commands_;
    SnapshotStore& snapshots_;
    ruvia::worker_ref worker_;
    std::shared_ptr<infra::WakeLatch> wake_;
    DeadlineScheduler scheduler_;
    TcpTransport tcp_;
    SessionRuntime sessions_;
};

} // namespace service::collector
