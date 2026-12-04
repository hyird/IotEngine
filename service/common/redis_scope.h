#pragma once

#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace service::message {

// Redis SELECT 不隔离 Pub/Sub；共享频道由实际数据库配置显式派生。
class RedisChannelScope final {
  public:
    explicit RedisChannelScope(std::uint32_t database) noexcept {
        constexpr std::string_view base{ "iot:db:" };
        std::copy(base.begin(), base.end(), prefix_.begin());
        const auto end = std::to_chars(prefix_.data() + base.size(), prefix_.data() + prefix_.size() - 1, database).ptr;
        *end = ':';
        size_ = static_cast<std::size_t>(end - prefix_.data()) + 1;
    }

    [[nodiscard]] std::string name(std::initializer_list<std::string_view> parts) const {
        auto capacity = size_;
        for (const auto part : parts) {
            capacity += part.size();
        }
        std::string result;
        result.reserve(capacity);
        result.append(prefix_.data(), size_);
        for (const auto part : parts) {
            result.append(part);
        }
        return result;
    }

  private:
    std::array<char, 7 + 10 + 1> prefix_{};
    std::size_t size_{};
};

} // namespace service::message

namespace service::message::consumer {
inline std::string inputChannel(const RedisChannelScope& scope, std::string_view stream) {
    return scope.name({ "consumer:input:", stream });
}

inline std::string deadlineKey(std::string_view stream, std::string_view group) {
    return "iot:consumer:pending:" + std::string(group) + ":" + std::string(stream);
}

inline std::string deadlineChannel(const RedisChannelScope& scope, std::string_view stream, std::string_view group) {
    return scope.name({ "consumer:deadline:", group, ":", stream });
}
} // namespace service::message::consumer

namespace service::message {

enum class WorkerStreamTask : std::uint8_t {
    Telemetry,
    TelemetryHistory,
    TelemetryLatest,
    TelemetryAlerts,
    TelemetryDelivery,
    Freshness,
    FreshnessAlerts,
    CommandResult,
    Webhook,
    Reconciler,
    EdgeProjector,
    EdgeDispatcher,
    Gb28181Projector,
    EdgeIoDeadline,
    Count,
};

inline constexpr std::string_view kWorkerWakeStreamPrefix{ "iot:service:worker:" };
inline constexpr std::size_t kWorkerWakeCapacity = 100000;

inline std::string workerWakeStream(std::size_t workerIndex, std::string_view instance) {
    return std::string(kWorkerWakeStreamPrefix) + std::string(instance) + ":" + std::to_string(workerIndex) + ":wake";
}

inline std::string sharedWakeStream(std::string_view instance) {
    return "iot:service:" + std::string(instance) + ":work-available";
}

inline std::string workerWakeStream(std::optional<std::size_t> workerIndex, std::string_view instance) {
    return workerIndex ? workerWakeStream(*workerIndex, instance) : sharedWakeStream(instance);
}

inline constexpr std::array<std::string_view, static_cast<std::size_t>(WorkerStreamTask::Count)>
    kWorkerStreamTaskNames{ "telemetry", "telemetry-history", "telemetry-latest", "telemetry-alerts", "telemetry-delivery", "freshness", "freshness-alerts", "command-result", "webhook", "reconciler", "edge-projector", "edge-dispatcher", "gb28181-projector", "edge-io-deadline" };

inline constexpr std::string_view workerStreamTaskName(WorkerStreamTask task) {
    return kWorkerStreamTaskNames.at(static_cast<std::size_t>(task));
}

} // namespace service::message
