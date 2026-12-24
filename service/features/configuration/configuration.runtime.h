#pragma once

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::configuration {

class ConfigReconciliationRuntime final {
  public:
    ConfigReconciliationRuntime() = default;
    ConfigReconciliationRuntime(const ConfigReconciliationRuntime&) = delete;
    ConfigReconciliationRuntime& operator=(const ConfigReconciliationRuntime&) = delete;

    ~ConfigReconciliationRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    // 由同一 Worker 的数据库监听器调用；启动前的通知也要保留。
    void request() noexcept {
        requested_ = true;
        if (wake_) {
            wake_->notify();
        }
    }

    void stop() noexcept { tasks_.stop(); }

  private:
    ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<> tasks_;
    infra::WakeLatch* wake_{};
    bool requested_ = false;
};

} // namespace service::configuration
