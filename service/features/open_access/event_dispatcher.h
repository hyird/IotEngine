#pragma once

#include <cstdint>
#include <functional>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/infra/worker/wake.h"

namespace service::access::delivery {

ruvia::task<void> dispatch(ruvia::web_worker_context& context, infra::WakeLatch& wake, ruvia::stop_token stop, std::function<void(std::uint64_t)> published);

} // namespace service::access::delivery
