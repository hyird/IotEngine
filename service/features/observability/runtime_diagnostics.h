#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>

#include "service/features/observability/observability.types.h"

namespace service::observability {

class RuntimeDiagnostics final {
  public:
    void identifyWorker(std::size_t index);

    [[nodiscard]] std::string_view workerIndex() const noexcept { return workerIndex_; }

    [[nodiscard]] std::uint64_t revision() const;

    void setComponentStatus(std::string name, ComponentState state, std::string detail = {});

    [[nodiscard]] bool markComponentReady(std::string_view name);

    void incrementCounter(std::string_view name, std::uint64_t amount = 1);

    void setGauge(std::string_view name, std::int64_t value);

    bool setAlertState(std::string name, bool active, std::string detail = {});

    [[nodiscard]] bool areComponentsReady() const;

    [[nodiscard]] std::string healthJson() const;

    [[nodiscard]] std::string prometheus() const;

  private:
    std::string workerIndex_;
    std::uint64_t revision_ = 0;

    static std::int64_t nowMilliseconds();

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
