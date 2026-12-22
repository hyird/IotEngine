#pragma once

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/command/command.message.h"
#include "service/common/worker/port.h"

namespace service::common {

struct CommandDispatchPort final {
    ruvia::task<service::message::command::SubmitResult> (*submit)(
        ruvia::context&,
        const service::message::command::SubmitRequest&
    ){};

    [[nodiscard]] explicit operator bool() const noexcept {
        return submit != nullptr;
    }
};

} // namespace service::common
