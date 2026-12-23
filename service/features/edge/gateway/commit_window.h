#pragma once

#include <cstddef>
#include <functional>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_ref.h>

#include "service/features/ingest/ingest.processor.h"
#include "service/infra/worker/wake.h"

namespace service::edge::gateway {

// 一个会话已投递、等待归属方提交的样本。会话因此能连续读取报文，不必逐条等待事务。
// 只在会话所在 Worker 上使用，寿命须覆盖 scope 中的任务。
class CommitWindow final {
  public:
    static constexpr std::size_t kCapacity = 256;

    // 任一样本提交失败时调用一次 failed，之后不再确认任何样本。
    CommitWindow(const ruvia::worker_ref& worker, ruvia::task_group& scope, std::function<void(std::string_view)> failed);

    // 提交后才执行 confirm；提交失败或会话停止时直接丢弃它。
    void track(telemetry::Receipt receipt, ruvia::task<void> confirm);

    // 在途样本低于上限或 stop 请求后返回。
    [[nodiscard]] ruvia::task<void> available(ruvia::stop_token stop);

    [[nodiscard]] std::size_t pending() const noexcept { return pending_; }

  private:
    ruvia::task<void> settle(telemetry::Receipt receipt, ruvia::task<void> confirm);

    ruvia::task_group& scope_;
    const std::function<void(std::string_view)> failed_;
    infra::WakeLatch released_;
    std::size_t pending_{};
};

} // namespace service::edge::gateway
