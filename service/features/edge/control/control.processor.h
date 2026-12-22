#pragma once

#include <chrono>
#include <optional>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"

namespace service::edge {

class NodeCommandDispatcher final {
  public:
    static ruvia::task<std::optional<std::chrono::milliseconds>> expirePendingIo(ruvia::web_worker_context& context);

    static ruvia::task<void> executeOperation(ruvia::context& context, service::message::edge::NodeOperation operation, std::string_view nodeId, std::string_view requestPayload, ruvia::stop_token stop = {});
};

[[nodiscard]] common::EdgeNodePort nodePort();

} // namespace service::edge
