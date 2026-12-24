#pragma once

#include <array>
#include <span>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/collector/protocol_task.h"

namespace service::command {

class ResultProjector final {
  public:
    static constexpr std::array<std::string_view, 2> kAcceptingStatuses{ "DISPATCHING", "AWAITING_RESULT" };
    [[nodiscard]] static std::string_view collectorState(bool success, std::string_view reason) noexcept;
    static ruvia::task<void> project(ruvia::upgraded_context& context, std::span<const message::CommandResult> messages);
    static ruvia::task<void> project(ruvia::web_worker_context& context, std::span<const message::CommandResult> messages, ruvia::stop_token stop);
};

} // namespace service::command
