#pragma once

#include "service/infra/worker/task_group.h"

namespace service::vpn {

class VpnHubProcessor;

class VpnHubRuntime final {
  public:
    explicit VpnHubRuntime(VpnHubProcessor& processor) : processor_(processor) {}

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    VpnHubProcessor& processor_;
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::vpn
