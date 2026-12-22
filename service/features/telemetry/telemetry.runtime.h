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

#include "service/common/messaging/redis_scope.h"
#include "service/common/worker/identity.h"
#include "service/features/telemetry/telemetry.processor.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/task_group.h"

namespace service::telemetry {

class TelemetryIngestRuntime final {
  public:
    TelemetryIngestRuntime() = default;
    TelemetryIngestRuntime(const TelemetryIngestRuntime&) = delete;
    TelemetryIngestRuntime& operator=(const TelemetryIngestRuntime&) = delete;

    ~TelemetryIngestRuntime() { stop(); }

    void start(const infra::WorkerLaunch& launch);

    void stop() noexcept { tasks_.stop(); }

  private:
    struct Route final {
        Consumer consumer;
        std::string_view name;
    };

    static constexpr std::string_view kGroup = "iot-engine:telemetry-persistence";
    static constexpr std::array<Route, 4> kRoutes{ { { Consumer::Dispatch, "dispatch" }, { Consumer::History, "history" }, { Consumer::Latest, "latest" }, { Consumer::Delivery, "delivery" } } };

    ruvia::task<void> consume(ruvia::web_worker_context& context, const Route& route, infra::StartupSignal& ready, ruvia::stop_token stop);

    ruvia::task<void> maintainFreshness(ruvia::web_worker_context& context, infra::StartupSignal& ready, ruvia::stop_token stop);

    infra::WorkerTaskGroup<kRoutes.size() + 1> tasks_;
};

} // namespace service::telemetry
