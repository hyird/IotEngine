#pragma once

#include <chrono>
#include <optional>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

namespace service::access::delivery {

class TargetDelivery;

class DeliveryRetryScheduler final {
  public:
    explicit DeliveryRetryScheduler(TargetDelivery& targets) : targets_(targets) {}

    using Deadline = std::optional<std::chrono::steady_clock::time_point>;

    [[nodiscard]] Deadline deadline() const noexcept { return deadline_; }

    [[nodiscard]] bool due(bool changed) const noexcept {
        return changed || (deadline_ && *deadline_ <= std::chrono::steady_clock::now());
    }

    ruvia::task<void> runDue(ruvia::web_worker_context& context, ruvia::stop_token stop);

  private:
    TargetDelivery& targets_;
    Deadline deadline_;
};

} // namespace service::access::delivery
