#pragma once

#include <span>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/collector/protocol_task.h"
#include "service/common/command/command.message.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/port.h"

namespace service::common {

struct CommandDispatchPort final {
    ruvia::task<service::message::command::SubmitResult> (*submit)(
        ruvia::context&,
        const service::message::command::SubmitRequest&
    ){};

    // 返回即表示命令终态和相应事件已在同一事务内提交。
    ruvia::task<void> (*project)(ruvia::db_executor, UuidV7State&, std::span<const message::CommandResult>){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return submit != nullptr && project != nullptr;
    }
};

} // namespace service::common
