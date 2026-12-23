#pragma once

#include <functional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/stream.h"
#include "service/infra/worker/task_group.h"

namespace service::infra::redis {

const ruvia::redis_script& partitionScript();

// Names are ASCII identifiers. Length framing leaves field values binary-safe.
std::string packFields(std::span<const message::StreamField> fields);

using ApplyBatch = std::function<ruvia::task<void>(const std::vector<message::StreamMessage>&)>;
ruvia::task<void> consumePartitions(ruvia::web_worker_context& context, std::string_view root, std::string_view group, StartupSignal& ready, ruvia::stop_token stop, ApplyBatch apply);

} // namespace service::infra::redis
