#pragma once

#include <cstddef>
#include <deque>
#include <memory>

#include <ruvia/context.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/access/access.message.h"
#include "service/infra/worker/wake.h"

namespace service::access {

class AccessAuditor final {
  public:
    explicit AccessAuditor(const ruvia::worker_ref& worker) : wake_(worker) {}

    static ruvia::task<void> publish(ruvia::context& context, const message::access::AuditRequest& request);
    ruvia::task<void> run(ruvia::web_worker_context& context, ruvia::stop_token stop);

  private:
    struct Batch;
    infra::WakeLatch wake_;
    std::deque<std::shared_ptr<Batch>> batches_;
    std::size_t bytes_{};
    bool closing_{};
};

struct AccessWorker final {
    bool allowPrivateOutbound{};
    AccessAuditor* auditor{};
};

} // namespace service::access
