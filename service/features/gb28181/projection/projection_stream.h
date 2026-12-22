#pragma once

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/event_loop_ref.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/live/live.port.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/worker/identity.h"

namespace service::gb28181 {

class ProjectionStream final {
  public:
    // Collector: keep the original order while repairing a lost transport entry.
    [[nodiscard]] static ruvia::task<bool> persist(
        const ruvia::redis_executor& connection,
        const common::WorkerIdentity& identity,
        const ruvia::worker_ref& worker,
        const std::shared_ptr<common::LivePort>& hub,
        ruvia::stop_token stop,
        std::vector<service::message::StreamField> fields,
        const std::string& projectionId
    );

    // Service: apply one delivered event and atomically acknowledge its receipt.
    [[nodiscard]] static ruvia::task<void> consume(
        ruvia::web_worker_context& context,
        const ruvia::redis_executor& redis,
        const service::message::RedisChannelScope& scope,
        std::string_view stream,
        const service::message::StreamMessage& message
    );
};

} // namespace service::gb28181
