#pragma once

#include <span>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/collector/protocol_task.h"
#include "service/common/command/command.message.h"
#include "service/common/http/http.h"
#include "service/common/worker/port.h"

namespace service::common {

inline constexpr std::string_view kDiscardEdgeCommand = "edge.command.discard";

struct CommandDispatchPort final {
    ruvia::task<Result<service::message::command::SubmitResult>> (*submit)(
        ruvia::context&,
        const service::message::command::SubmitRequest&
    ){};

    // 终态与事件一起提交，提交结果不明时由产生回执的 Worker 复查。
    ruvia::task<void> (*project)(ruvia::upgraded_context&, std::span<const message::CommandResult>){};
    ruvia::task<void> (*discard)(ruvia::web_worker_context&, std::string_view){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return submit != nullptr && project != nullptr && discard != nullptr;
    }
};

} // namespace service::common
