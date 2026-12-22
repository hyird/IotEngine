#pragma once

#include <vector>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/stream.h"

namespace service::access::delivery {

ruvia::task<void> persistResults(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages);

} // namespace service::access::delivery
