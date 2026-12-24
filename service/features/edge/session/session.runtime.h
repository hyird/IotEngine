#pragma once

#include <optional>

#include <ruvia/stop_token.h>
#include <ruvia/web_worker.h>

#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::edge {

class SessionDispatchRuntime final {
  public:
    explicit SessionDispatchRuntime(bool deadlines) {
        if (deadlines) {
            deadlines_.emplace();
        }
    }

    SessionDispatchRuntime(const SessionDispatchRuntime&) = delete;
    SessionDispatchRuntime& operator=(const SessionDispatchRuntime&) = delete;

    ~SessionDispatchRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    // 同 Worker 的 PostgreSQL LISTEN 在 IO 任务提交及重连后调用。
    void requestIo() noexcept {
        if (ioWake_) {
            ioWake_->notify();
        }
    }

    void stop() noexcept {
        tasks_.stop();
        if (deadlines_) {
            deadlines_->stop();
        }
    }

  private:
    ruvia::task<void> expireSessions(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    ruvia::task<void> expireIo(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<> tasks_;
    std::optional<infra::WorkerTaskGroup<2>> deadlines_;
    infra::WakeLatch* ioWake_{};
};

} // namespace service::edge
