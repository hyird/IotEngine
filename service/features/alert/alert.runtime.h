#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/timeout_duration.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_timer.h>

#include "service/common/worker/identity.h"
#include "service/utils/worker_task.h"

namespace service::alert {

// Each Worker owns its tasks; consumer groups claim durable telemetry and
// configuration work, while offline evaluations run only at actual deadlines.
class AlertRuntime final {
  public:
    AlertRuntime() = default;
    AlertRuntime(const AlertRuntime&) = delete;
    AlertRuntime& operator=(const AlertRuntime&) = delete;

    ~AlertRuntime() { stop(); }

    void start(ruvia::web_worker_ref worker);

    void stop() noexcept;

  private:
    // Preserve deployed consumer groups so upgrades recover pending messages.
    static constexpr std::string_view kTelemetryGroup{ "iot-engine:telemetry-persistence:alerts" };
    static constexpr std::string_view kMetadataGroup{ "iot-engine:alert-metadata" };
    static constexpr auto kFailureBackoff = std::chrono::milliseconds(250);

    static std::string consumerName(const service::common::WorkerIdentity& identity);

    ruvia::task<void> consumeTelemetry(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop);

    ruvia::task<void> maintain(ruvia::web_worker_context& context, service::utils::WorkerReady& ready, ruvia::stop_token stop);

    std::optional<ruvia::stop_source> stop_;
    std::optional<ruvia::root_task<void>> maintenance_;
    std::optional<ruvia::root_task<void>> telemetry_;
};

} // namespace service::alert
