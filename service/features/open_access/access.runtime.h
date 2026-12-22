#pragma once

#include "service/infra/worker/task_group.h"

namespace service::access {

class AccessDeliveryRuntime final {
  public:
    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::access
