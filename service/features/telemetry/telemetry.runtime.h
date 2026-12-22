#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/messaging/envelope.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/worker/identity.h"
#include "service/features/telemetry/telemetry.processor.h"
#include "service/utils/log.h"
#include "service/utils/redis.h"
#include "service/utils/worker_task.h"

namespace service::telemetry {

class PersistenceRuntime final {
  public:
    PersistenceRuntime() = default;
    PersistenceRuntime(const PersistenceRuntime&) = delete;
    PersistenceRuntime& operator=(const PersistenceRuntime&) = delete;

    ~PersistenceRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker);

    void stop() noexcept;

  private:
    struct Route final {
        Consumer consumer;
        std::string_view name;
    };

    static constexpr std::string_view kGroup = "iot-engine:telemetry-persistence";
    static constexpr std::array<Route, 4> kRoutes{ { { Consumer::Dispatch, "dispatch" }, { Consumer::History, "history" }, { Consumer::Latest, "latest" }, { Consumer::Delivery, "delivery" } } };

    ruvia::task<void> consume(ruvia::web_worker_context& context, const Route& route, utils::WorkerReady& ready, ruvia::stop_token stop);

    ruvia::task<void> maintainFreshness(ruvia::web_worker_context& context, utils::WorkerReady& ready, ruvia::stop_token stop);

    std::unique_ptr<ruvia::stop_source> stop_;
    std::array<std::optional<ruvia::root_task<void>>, kRoutes.size() + 1> stopped_;
};

} // namespace service::telemetry
