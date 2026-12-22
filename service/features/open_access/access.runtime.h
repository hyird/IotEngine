#pragma once

#include "service/infra/worker/task_group.h"

namespace service::access {

class AccessDeliveryRuntime final {
  public:
    explicit AccessDeliveryRuntime(bool allowPrivateOutbound) : allowPrivateOutbound_(allowPrivateOutbound) {}

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    bool allowPrivateOutbound_;
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::access
