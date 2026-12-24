#pragma once

#include <cstddef>
#include <functional>
#include <optional>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/task_group.h>
#include <ruvia/worker_ref.h>

#include "service/features/ingest/ingest.processor.h"
#include "service/infra/worker/wake.h"

namespace service::edge::gateway {

// 会话按在途窗口连续读取报文，等待本地批次提交后再确认。
// 只在会话所在 Worker 上使用，寿命须覆盖 scope 中的任务。
class CommitWindow final {
  public:
    static constexpr std::size_t kCapacity = 256;

    // 任一样本提交失败时调用一次 failed，之后不再确认任何样本。
    CommitWindow(const ruvia::worker_ref& worker, ruvia::task_group& scope, telemetry::Buffer& buffer, std::function<void(std::string_view)> failed);

    // 仅前一条样本仍在交接时暂停准入。提交后才执行 confirm，失败或会话停止时丢弃。
    [[nodiscard]] ruvia::task<void> track(std::optional<message::ParsedDeviceMessage>& sample, ruvia::task<void> confirm);

    // 在途样本低于上限或 stop 请求后返回。
    [[nodiscard]] ruvia::task<void> available(ruvia::stop_token stop);

  private:
    ruvia::task<void> handoff(message::ParsedDeviceMessage sample);
    ruvia::task<void> settle(ruvia::task<void> committed, ruvia::task<void> confirm);

    ruvia::task_group& scope_;
    telemetry::Buffer& buffer_;
    const std::function<void(std::string_view)> failed_;
    infra::WakeLatch released_;
    std::size_t pending_{};
    bool handingOff_{};
};

} // namespace service::edge::gateway
