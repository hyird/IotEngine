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

// 每个 Service Worker 以同一消费组认领遥测同步副本；整批处理提交后才确认并删除条目。
class DataSyncRuntime final {
  public:
    DataSyncRuntime() = default;
    DataSyncRuntime(const DataSyncRuntime&) = delete;
    DataSyncRuntime& operator=(const DataSyncRuntime&) = delete;

    ~DataSyncRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    static constexpr std::string_view kTelemetryGroup{ "iot-engine:telemetry-persistence:sync" };
    static constexpr auto kFailureBackoff = std::chrono::milliseconds(250);

    ruvia::task<void> consumeTelemetry(ruvia::web_worker_context& context, service::infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::sync
