#pragma once

#include <filesystem>

#include "service/infra/worker/task_group.h"
#include "service/infra/worker/work_signal.h"

namespace service::edge::gateway {

class FirmwareCleanupRuntime final {
  public:
    FirmwareCleanupRuntime(std::filesystem::path directory, infra::WorkSignal& signal);

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    const std::filesystem::path directory_;
    infra::WorkSignal& signal_;
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::edge::gateway
