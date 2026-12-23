#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/timeout_duration.h>

#include "service/features/collector/collector.types.h"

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
    using namespace std::chrono;
    const auto period = duration_cast<milliseconds>(std::clamp(interval, seconds(1), seconds(86400)));
    const auto epoch = floor<milliseconds>(now.time_since_epoch());
    const auto phase = milliseconds(stablePollHash(deviceId)) % period;
    // 只取严格晚于当前时刻的相位，跳过错过的轮次。延迟以当前整毫秒为起点。
    auto delay = (phase - epoch % period) % period;
    if (delay <= milliseconds::zero()) {
        delay += period;
    }
    return delay;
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

// 主动批量建连的秒采从第一轮就错峰。注册触发、单设备和长周期仍然即时首采。
[[nodiscard]] inline bool staggerFirstPoll(const LinkDefinition& link, const DeviceDefinition& device, const RuntimeSnapshot& snapshot) noexcept {
    return link.mode == "TCP Client" && snapshot.devices.size() > 1 && device.readInterval == 1 && !device.elements.empty();
}

// 每台设备独占轮询时钟；不复用请求、握手或控制命令的应答超时。
class PollSchedule {
    using Clock = std::chrono::steady_clock;
    using Milliseconds = std::chrono::milliseconds;

  public:
    void begin(Clock::time_point now = Clock::now()) noexcept {
        // 即时首采和迟到的回调可能恰好紧邻下一相位，至少隔开半个最短采集周期。
        earliest_ = std::chrono::floor<Milliseconds>(now.time_since_epoch()) + Milliseconds(500);
    }

    [[nodiscard]] bool openFastRead(std::int64_t durationSeconds, Clock::time_point now = Clock::now()) noexcept {
        fastRead_.open(durationSeconds, now);
        if (!fastRead_.active(now)) {
            return false;
        }
        earliest_ = Milliseconds::min();
        return true;
    }

    [[nodiscard]] bool missed(Clock::time_point now = Clock::now()) const noexcept {
        return std::chrono::floor<Milliseconds>(now.time_since_epoch()) >= expires_;
    }

    void arm(const DeviceDefinition& device, const std::string& connectionId, std::uint64_t token, std::vector<ProtocolAction>& actions, std::optional<Milliseconds> retry = std::nullopt, Clock::time_point now = Clock::now()) {
        const auto interval = fastRead_.pollInterval(device.readInterval, device.commandFastReadInterval, now);
        const auto epoch = std::chrono::floor<Milliseconds>(now.time_since_epoch());
        auto delay = retry ? *retry : staggeredPollDelay(device.id, interval, now);
        if (!retry && epoch + delay < earliest_) {
            delay += interval;
        }
        expires_ = epoch + delay + interval;

        // 发布、指令完成可能挂起；先注册下一轮。应答超时则始终在 Send 后注册。
        auto position = actions.end();
        if (!actions.empty() && (actions.back().kind == ProtocolActionKind::CompleteCommand || actions.back().kind == ProtocolActionKind::FailCommand)) {
            --position;
        }
        const auto deadline = ruvia::deadline_after(retry ? now : Clock::time_point(epoch), delay);
        actions.insert(position, ProtocolAction{ .kind = ProtocolActionKind::ScheduleDeadline, .connectionId = connectionId, .deviceId = device.id, .deviceCode = device.code, .deadlineToken = token, .pollAt = deadline });
    }

  private:
    FastReadWindow fastRead_;
    Milliseconds earliest_ = Milliseconds::min();
    Milliseconds expires_ = Milliseconds::max();
};

} // namespace service::collector
