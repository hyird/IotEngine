#pragma once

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

#include "service/common/edge/edge.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/worker/identity.h"
#include "service/utils/worker_task.h"

namespace service::edge {

class DispatcherRuntime final {
  public:
    DispatcherRuntime() = default;
    DispatcherRuntime(const DispatcherRuntime&) = delete;
    DispatcherRuntime& operator=(const DispatcherRuntime&) = delete;

    ~DispatcherRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker);

    void stop() noexcept;

  private:
    ruvia::task<void> expireSessions(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop);

    ruvia::task<void> run(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop);

    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
    std::optional<ruvia::root_task<void>> leasesStopped_;
};

} // namespace service::edge
