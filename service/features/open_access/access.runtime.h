#pragma once

#include <string>

#include "service/features/open_access/access.types.h"
#include "service/infra/worker/task_group.h"

namespace service::access {

class AccessDeliveryRuntime final {
  public:
    explicit AccessDeliveryRuntime(bool allowPrivateOutbound) : allowPrivateOutbound_(allowPrivateOutbound) {}

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    bool allowPrivateOutbound_;
    delivery::BoundDevices boundDevices_;
    std::string revision_;
    infra::WorkerTaskGroup<2> tasks_;
};

} // namespace service::access
