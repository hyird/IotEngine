#pragma once

#include <string>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/gb28181/gb28181.message.h"

namespace service::gb28181 {

class CommandDispatcher final {
  public:
    [[nodiscard]] static ruvia::task<std::string> execute(
        ruvia::context& context,
        std::string_view operation,
        const service::message::gb28181::ControlRequest& input
    );
};

} // namespace service::gb28181
