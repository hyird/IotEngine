#pragma once

#include "service/infra/worker/task_group.h"
#include "service/infra/worker/work_signal.h"

namespace service::configuration {

class ConfigReconciliationRuntime final {
  public:
    explicit ConfigReconciliationRuntime(infra::WorkSignal& changes) : changes_(changes) {}

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    infra::WorkSignal& changes_;
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::configuration
