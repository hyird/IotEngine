#pragma once

#include <algorithm>
#include <chrono>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/worker/identity.h"
#include "service/infra/worker/task_group.h"

namespace service::configuration {

class ConfigReconciliationRuntime final {
  public:
    ConfigReconciliationRuntime() = default;
    ConfigReconciliationRuntime(const ConfigReconciliationRuntime&) = delete;
    ConfigReconciliationRuntime& operator=(const ConfigReconciliationRuntime&) = delete;

    ~ConfigReconciliationRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    static constexpr std::string_view kGroup = "iot-engine:runtime-reconciler";
    static constexpr std::size_t kBatchSize = 256;
    static constexpr std::size_t kCoalesceLimit = 4096;
    static constexpr auto kCoalesceWindow = std::chrono::milliseconds(25);

    ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::configuration
