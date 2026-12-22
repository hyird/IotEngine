#pragma once

#include <vector>

#include <ruvia/context.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/access/access.message.h"
#include "service/common/messaging/stream.h"

namespace service::access {

class AccessAuditor final {
  public:
    static ruvia::task<void> publish(ruvia::context& context, const message::access::AuditRequest& request);
    static ruvia::task<void> persist(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages);
};

} // namespace service::access
