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

#include "service/common/messaging/redis_scope.h"
#include "service/common/worker/identity.h"
#include "service/infra/worker/task_group.h"

namespace service::command {

class CommandDispatchRuntime final {
  public:
    CommandDispatchRuntime() = default;
    CommandDispatchRuntime(const CommandDispatchRuntime&) = delete;
    CommandDispatchRuntime& operator=(const CommandDispatchRuntime&) = delete;

    ~CommandDispatchRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    static constexpr std::string_view kGroup = "iot-engine:command-result";

    ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::command
