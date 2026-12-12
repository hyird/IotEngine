#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <string_view>

#include <ruvia/timeout_duration.h>

namespace service::collector {

// std::hash is not required to stay stable between builds. Keep the polling phase derived from
// the persisted device id so configuration reloads do not collapse every device onto one tick.
[[nodiscard]] inline std::uint32_t stablePollHash(std::string_view deviceId) noexcept {
    std::uint32_t value = 2166136261U;
    for (const auto byte : deviceId) {
        value ^= static_cast<std::uint8_t>(byte);
        value *= 16777619U;
    }
    value ^= value >> 16U;
    value *= 0x7feb352dU;
    value ^= value >> 15U;
    value *= 0x846ca68bU;
    value ^= value >> 16U;
    return value;
}

[[nodiscard]] inline std::chrono::milliseconds staggeredPollDelay(
    std::string_view deviceId,
    std::chrono::seconds interval,
    std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now()
) noexcept {
    const auto intervalSeconds = interval.count();
    if (intervalSeconds <= 1) {
        return std::chrono::seconds(1);
    }

    const auto epochSeconds =
        std::chrono::duration_cast<std::chrono::seconds>(now.time_since_epoch()).count();
    const auto currentPhase =
        ((epochSeconds % intervalSeconds) + intervalSeconds) % intervalSeconds;
    const auto targetPhase = static_cast<std::int64_t>(
        stablePollHash(deviceId) % static_cast<std::uint64_t>(intervalSeconds)
    );
    auto delaySeconds = targetPhase - currentPhase;
    if (delaySeconds <= 0) {
        delaySeconds += intervalSeconds;
    }
    return std::chrono::seconds(delaySeconds);
}

// 写命令回读后的快读窗口（Modbus、S7、MC、FINS、DL/T645 共用）：回读完成时按 commandFastReadDuration
// 打开窗口（0 关闭），窗口内的轮询周期取 commandFastReadInterval，窗口外取 readInterval。
class FastReadWindow {
  public:
    void open(std::int64_t durationSeconds, std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now()) noexcept {
        until_ = ruvia::deadline_after(now, std::chrono::seconds(std::clamp<std::int64_t>(durationSeconds, 0, 3600)));
    }

    [[nodiscard]] bool active(std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now()) const noexcept {
        return now < until_;
    }

    [[nodiscard]] std::chrono::seconds pollInterval(std::int64_t readInterval, std::int64_t fastReadInterval, std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now()) const noexcept {
        return std::chrono::seconds(std::clamp<std::int64_t>(active(now) ? fastReadInterval : readInterval, 1, 86400));
    }

  private:
    std::chrono::steady_clock::time_point until_{};
};

} // namespace service::collector
