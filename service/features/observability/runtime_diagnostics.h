#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "service/common/observability/observability.message.h"
#include "service/features/observability/observability.types.h"

namespace service::observability {

class RuntimeDiagnostics final {
  public:
    static constexpr auto kHeartbeatInterval = std::chrono::seconds(5);

    void identifyWorker(std::size_t index);

    [[nodiscard]] std::string_view workerIndex() const noexcept { return workerIndex_; }

    void heartbeat(std::chrono::steady_clock::time_point now);

    void setComponentStatus(std::string name, ComponentState state, std::string detail = {});

    [[nodiscard]] bool markComponentReady(std::string_view name);

    void incrementCounter(std::string_view name, std::uint64_t amount = 1);

    void setGauge(std::string_view name, std::int64_t value);

    void setOutbox(std::int64_t pending, std::int64_t deadLettered, std::int64_t oldestAtMs);

    bool setAlertState(std::string name, bool active, std::string detail = {});

    [[nodiscard]] message::worker_metrics::WorkerHealth health() const;

    [[nodiscard]] static std::string prometheus(std::span<const RuntimeDiagnostics> workers);

  private:
    std::string workerIndex_;
    std::chrono::steady_clock::time_point expires_{};
    std::optional<std::int64_t> oldestOutboxAtMs_;

    [[nodiscard]] bool areAllComponentsReadyLocked() const;

    [[nodiscard]] bool hasActiveAlertLocked() const;

    static std::string_view stateName(ComponentState state);

    static std::string escape(std::string_view input);

    static std::string sanitizeMetric(std::string_view input);

    mutable std::mutex mutex_;
    std::map<std::string, ComponentStatus, std::less<>> components_;
    std::map<std::string, std::uint64_t, std::less<>> counters_;
    std::map<std::string, std::int64_t, std::less<>> gauges_;
    std::map<std::string, AlertStatus, std::less<>> alerts_;
};

} // namespace service::observability
