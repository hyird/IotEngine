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
#include "service/utils/worker_task.h"

namespace service::sync {

// 每个 Service Worker 以同一消费组认领遥测同步副本；整批处理提交后才确认并删除条目。
class SyncRuntime final {
  public:
    SyncRuntime() = default;
    SyncRuntime(const SyncRuntime&) = delete;
    SyncRuntime& operator=(const SyncRuntime&) = delete;

    ~SyncRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker);

    void stop() noexcept;

  private:
    static constexpr std::string_view kTelemetryGroup{ "iot-engine:telemetry-persistence:sync" };
    static constexpr auto kFailureBackoff = std::chrono::milliseconds(250);

    ruvia::task<void> consumeTelemetry(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop);

    std::optional<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> telemetry_;
};

} // namespace service::sync
