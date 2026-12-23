#pragma once

#include <array>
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

// Every row carries partition_version and partition_id. A cold, transferred or
// replayed partition marks its whole batch partition_reset=1. The first row
// alone carries the alert, sync and delivery revisions sampled at claim time.
// A nonempty result is published only as part of a successful fenced ACK.
using ApplyBatch = std::function<ruvia::task<std::string>(const std::vector<message::StreamMessage>&)>;
ruvia::task<void> consumePartitions(ruvia::web_worker_context& context, std::string_view root, std::string_view group, StartupSignal& ready, ruvia::stop_token stop, std::array<std::string_view, 3> revisions, std::string channel, ApplyBatch apply);

} // namespace service::infra::redis
