#pragma once

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/gb28181/gb28181.message.h"

namespace service::gb28181 {

class CommandDispatcher final {
  public:
    [[nodiscard]] static ruvia::task<message::gb28181::ControlResult> execute(ruvia::context& context, message::gb28181::ControlRequest request);
};

} // namespace service::gb28181
