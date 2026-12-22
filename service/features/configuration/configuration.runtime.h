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
#include "service/utils/worker_task.h"

namespace service::configuration {

class Reconciler final {
  public:
    Reconciler() = default;
    Reconciler(const Reconciler&) = delete;
    Reconciler& operator=(const Reconciler&) = delete;

    ~Reconciler() { stop(); }

    void start(ruvia::web_worker_ref worker);

    void stop() noexcept;

  private:
    static constexpr std::string_view kGroup = "iot-engine:runtime-reconciler";
    static constexpr std::size_t kBatchSize = 256;
    static constexpr std::size_t kCoalesceLimit = 4096;
    static constexpr auto kCoalesceWindow = std::chrono::milliseconds(25);

    ruvia::task<void> run(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop);

    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
};

} // namespace service::configuration
