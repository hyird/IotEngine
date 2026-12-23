#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/alert/alert.port.h"
#include "service/common/telemetry/parsed.message.h"

namespace service::alert {

// One decoded report is shared by every rule for this device.
using PointValues = std::map<std::string, std::string, std::less<>>;

class Conditions final {
  public:
    struct Result final {
        bool matched{};
        std::int64_t nextOfflineAtMs{};
        bool offlineReached{};
    };

    Conditions(std::string_view json, bool all);

    [[nodiscard]] bool usesOffline() const noexcept { return !durations_.empty(); }

    [[nodiscard]] bool usesValues() const noexcept { return !comparisons_.empty(); }

    [[nodiscard]] bool needsPrevious() const noexcept { return needsPrevious_; }

    [[nodiscard]] Result evaluate(const PointValues& sample, const PointValues& previous, std::int64_t activityAtMs, std::int64_t nowMs) const;

  private:
    struct Comparison final {
        std::string key;
        std::string op;
        std::string expected;
        std::optional<unsigned> bit;
        [[nodiscard]] bool matches(const PointValues& sample, const PointValues& previous) const;
    };

    bool all_;
    bool needsPrevious_{};
    std::vector<Comparison> comparisons_;
    std::vector<std::int64_t> durations_;
};

namespace metadata {

inline constexpr std::string_view kRuleDevicesKey{ "iot:alert:rule-devices" };
inline constexpr std::string_view kOfflineRulesKey{ "iot:alert:offline-rules" };

struct Rule final {
    std::string id;
    std::string version;
    Conditions conditions;
};

struct DeviceRules final {
    std::vector<Rule> entries;
    bool offline{};
    bool values{};
    bool previous{};
};

struct RuleCache final {
    using Index = std::map<std::string, DeviceRules, std::less<>>;
    std::string revision;
    std::shared_ptr<const Index> rules;
};

ruvia::task<void> loadRules(ruvia::web_worker_context& context, std::string_view revision);
ruvia::task<void> refresh(ruvia::web_worker_context& context);

} // namespace metadata

[[nodiscard]] common::AlertControlPort controlPort();

class AlertEvaluator final {
  public:
    // The telemetry dispatcher has already applied the configuration fence and
    // device index. Empty activity reports must never replace the sample pair.
    static ruvia::task<void> evaluateTelemetry(
        ruvia::web_worker_context& context,
        std::span<const service::message::ParsedDeviceMessage* const> messages,
        bool offlineRules
    );
    static ruvia::task<std::optional<std::int64_t>> nextOfflineDeadline(ruvia::web_worker_context& context);
    static ruvia::task<void> evaluateOfflineDue(ruvia::web_worker_context& context);
};

} // namespace service::alert
