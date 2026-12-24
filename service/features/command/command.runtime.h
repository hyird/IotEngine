#pragma once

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
    infra::WorkerTaskGroup<4> tasks_;
};

} // namespace service::command
