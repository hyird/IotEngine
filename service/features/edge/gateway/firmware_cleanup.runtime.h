#pragma once

#include <atomic>
#include <filesystem>
#include <memory>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_ref.h>

#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::edge::gateway {

// 启动时绑定一次，之后只有归属 Worker 能访问唤醒器。所有来源共用一个待处理通知。
class FirmwareCleanupSignal final : public std::enable_shared_from_this<FirmwareCleanupSignal> {
  public:
    [[nodiscard]] std::shared_ptr<infra::WakeLatch> bind(ruvia::worker_ref worker);
    void request();

  private:
    ruvia::worker_ref worker_;
    std::weak_ptr<infra::WakeLatch> wake_;
    std::atomic_flag posted_{};
};

class FirmwareCleanupRuntime final {
  public:
    FirmwareCleanupRuntime(std::filesystem::path directory, FirmwareCleanupSignal& signal);

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    const std::filesystem::path directory_;
    FirmwareCleanupSignal& signal_;
    infra::WorkerTaskGroup<> tasks_;
};

} // namespace service::edge::gateway
