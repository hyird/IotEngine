#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/worker/identity.h"
#include "service/infra/worker/task_group.h"

namespace service::sync {

// 同步组按分区认领，提交后独立确认。
class DataSyncRuntime final {
  public:
    DataSyncRuntime() = default;
    DataSyncRuntime(const DataSyncRuntime&) = delete;
    DataSyncRuntime& operator=(const DataSyncRuntime&) = delete;

    ~DataSyncRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    ruvia::task<void> consumeTelemetry(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::sync
