#pragma once

#include "service/infra/worker/task_group.h"
#include "service/infra/worker/work_signal.h"

namespace service::edge {

class SessionDispatchRuntime final {
  public:
    SessionDispatchRuntime(infra::WorkSignal& sessions, infra::WorkSignal& io) : sessions_(sessions), io_(io) {}

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    static ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkSignal& sessions_;
    infra::WorkSignal& io_;
    infra::WorkerTaskGroup<3> tasks_;
};

} // namespace service::edge
