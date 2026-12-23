#pragma once

#include <atomic>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/derived/timer.processor.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/features/open_access/access.types.h"
#include "service/features/sync/sync.processor.h"
#include "service/features/telemetry/telemetry.processor.h"
#include "service/infra/worker/task_group.h"

namespace service::telemetry {

// Published once before the workers start. Only the target loop may lock its
// own hub or access its LiveView. The counter is an admission hint, not data.
struct LiveEndpoint final {
    ruvia::web_worker_ref worker;
    std::weak_ptr<live::LiveHub> hub;
    std::shared_ptr<const std::atomic_size_t> readers;
};

using LiveEndpoints = std::vector<LiveEndpoint>;

class Dispatcher final {
  public:
    explicit Dispatcher(const access::delivery::BindingIndex& bindings) : bindings_(bindings) {}

    void bind(std::shared_ptr<const LiveEndpoints> endpoints) { endpoints_ = std::move(endpoints); }

    ruvia::task<void> consume(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);
    ruvia::task<void> maintain(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);
    derived::DerivedRuntime timers;

  private:
    ruvia::task<std::string> apply(ruvia::web_worker_context& context, std::span<const message::StreamMessage> messages, ruvia::stop_token stop);
    const access::delivery::BindingIndex& bindings_;
    std::shared_ptr<const LiveEndpoints> endpoints_;
    TelemetryProcessor processor_;
    sync::SynchronizationProcessor sync_;
};

} // namespace service::telemetry
