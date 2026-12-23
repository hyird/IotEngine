#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/derived/derived.processor.h"
#include "service/infra/worker/task_group.h"
#include "service/infra/worker/wake.h"

namespace service::derived {

// One cancellable deadline per device and one wait per Worker. A timer only
// enqueues a trigger; its owning partition decides whether it is still current.
class DerivedRuntime final {
  public:
    ruvia::task<void> run(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);
    ruvia::task<void> fence(ruvia::web_worker_context& context, std::span<message::ParsedDeviceMessage> messages);
    void schedule(const std::string& deviceId, const Checkpoint& checkpoint);

  private:
    using Timers = std::multimap<std::int64_t, std::shared_ptr<const persistence::Trigger>>;
    ruvia::task<void> recover(ruvia::web_worker_context& context, ruvia::stop_token stop);
    ruvia::task<void> publishDue(ruvia::web_worker_context& context, ruvia::stop_token stop, std::int64_t now);

    Timers timers_;
    std::unordered_map<std::string, Timers::iterator> devices_;
    std::optional<infra::WakeLatch> wake_;
};

} // namespace service::derived
