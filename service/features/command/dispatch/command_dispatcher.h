#pragma once

#include <chrono>
#include <optional>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/infra/worker/task_group.h"

namespace service::command {

class CommandDispatcher final {
  public:
    static ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);
    [[nodiscard]] static std::string_view expiredState(bool claimPersisted) noexcept;

  private:
    // 认领、投递、过期处理后返回下轮等待时长；没有在途命令时只等唤醒。
    static ruvia::task<std::optional<std::chrono::milliseconds>> dispatch(ruvia::web_worker_context& context, ruvia::stop_token stop);
};

} // namespace service::command
