#pragma once

#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/infra/worker/task_group.h"

namespace service::command {

class CommandDispatcher final {
  public:
    static ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);
    static ruvia::task<void> settle(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);
    static ruvia::task<void> expire(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);
    static ruvia::task<void> verify(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);
    static ruvia::task<void> discard(ruvia::web_worker_context& context, std::string_view id);
    [[nodiscard]] static std::string_view expiredState(bool claimPersisted) noexcept;
};

} // namespace service::command
