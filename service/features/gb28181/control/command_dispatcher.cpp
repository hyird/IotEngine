#include "service/features/gb28181/control/command_dispatcher.h"

#include <chrono>
#include <exception>
#include <utility>

#include "service/common/http/http.h"
#include "service/features/gb28181/directory.h"
#include "service/features/gb28181/query/status_query.h"

namespace service::gb28181 {

ruvia::task<common::Result<message::gb28181::ControlResult>> CommandDispatcher::execute(ruvia::context& context, message::gb28181::ControlRequest request) {
    const auto directory = StatusQuery::requireEnabled(context);
    if (!directory) {
        co_return common::err(directory.error());
    }
    const auto route = (*directory)->route(request);
    if (!route) {
        co_return common::err(23002, "GB28181 连接归属不存在或已过期", 404);
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    Command command{ route->owner, std::move(request), deadline, context.stop_token() };
    try {
        // The bounded queue transfers this command exactly once. A lost or
        // cancelled reply never resubmits a possibly executed SDK operation.
        co_return co_await route->controls->submit(command, { .timeout_ = ruvia::operation_timeout(deadline), .stop_token_ = context.stop_token() });
    } catch (const std::exception& error) {
        co_return common::err(23004, error.what(), 502);
    }
}

} // namespace service::gb28181
