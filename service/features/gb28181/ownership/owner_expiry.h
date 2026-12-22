#pragma once

#include <chrono>
#include <optional>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

namespace service::gb28181 {

class OwnerExpiry final {
  public:
    // Re-enroll existing online aggregates once per process incarnation, including
    // those whose owner deadline disappeared during a Redis restart.
    [[nodiscard]] static ruvia::task<void> seed(ruvia::web_worker_context& context);

    // Claim due aggregates and return the delay until the next Redis deadline.
    [[nodiscard]] static ruvia::task<std::optional<std::chrono::milliseconds>> reconcileDue(ruvia::web_worker_context& context);
};

} // namespace service::gb28181
