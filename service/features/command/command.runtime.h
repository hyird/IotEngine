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
#include "service/utils/worker_task.h"

namespace service::command {

class CommandProcessingRuntime final {
  public:
    CommandProcessingRuntime() = default;
    CommandProcessingRuntime(const CommandProcessingRuntime&) = delete;
    CommandProcessingRuntime& operator=(const CommandProcessingRuntime&) = delete;

    ~CommandProcessingRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker);

    void stop() noexcept;

  private:
    static constexpr std::string_view kGroup = "iot-engine:command-result";

    ruvia::task<void> run(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop);

    std::unique_ptr<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> stopped_;
};

} // namespace service::command
