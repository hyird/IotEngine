#pragma once

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/gb28181/gb28181.message.h"
#include "service/common/http/http.h"

namespace service::gb28181 {

class CommandDispatcher final {
  public:
    [[nodiscard]] static ruvia::task<common::Result<message::gb28181::ControlResult>> execute(ruvia::context& context, message::gb28181::ControlRequest request);
};

} // namespace service::gb28181
