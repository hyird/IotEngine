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

    [[nodiscard]] const delivery::BindingIndex& bindings() const& noexcept { return bindings_; }

    const delivery::BindingIndex& bindings() const&& = delete;

  private:
    bool allowPrivateOutbound_;
    delivery::BindingIndex bindings_;
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::access
