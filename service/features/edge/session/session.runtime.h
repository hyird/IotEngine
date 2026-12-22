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
#include "service/infra/worker/task_group.h"

namespace service::edge {

class SessionDispatchRuntime final {
  public:
    SessionDispatchRuntime() = default;
    SessionDispatchRuntime(const SessionDispatchRuntime&) = delete;
    SessionDispatchRuntime& operator=(const SessionDispatchRuntime&) = delete;

    ~SessionDispatchRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    ruvia::task<void> expireSessions(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<2> tasks_;
};

} // namespace service::edge
