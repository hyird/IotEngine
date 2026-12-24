#pragma once

#include <span>
#include <string>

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

    // 终态和事件同事务提交后返回实际更新的命令 ID（逗号分隔），无变更时为空。
    ruvia::task<std::string> (*project)(ruvia::db_executor, UuidV7State&, std::span<const message::CommandResult>){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return submit != nullptr && project != nullptr;
    }
};

} // namespace service::common
