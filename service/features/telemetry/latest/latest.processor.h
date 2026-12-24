#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/collector/collector.message.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/features/live/live.processor.h"
#include "service/features/telemetry/latest/latest.entity.h"
#include "service/features/telemetry/state/state.processor.h"
#include "service/infra/redis/commands.h"

namespace service::telemetry::latest {

// 一帧已提交的实时上报。帧不可变，跨 Worker 只传递共享指针。
struct LiveDelta final {
    FramePtr frame;
    // 派生样本不刷新活动时间，为 0。
    std::int64_t lastReportAtMs{};
    std::int64_t onlineUntilMs{};
};

// 每个 Worker 只发布一份独立的设备索引，首位读者加入和末位离开时增删键。
// 归属 Worker 按批读取；不访问目标 Worker 的 LiveView 或连接。
class DeviceInterests final {
  public:
    // 0 表示没有设备读者。投递后由目标 Worker 按设备校验失效代次。
    [[nodiscard]] std::uint64_t generation() const noexcept { return generation_.load(); }

    // 全部命中时直接共享原批次，只有部分命中时才复制对应的帧引用。
    [[nodiscard]] std::optional<std::vector<LiveDelta>> filterDeltas(std::span<const LiveDelta> deltas) const;

  private:
    friend class LiveView;
    std::atomic_uint64_t generation_{};
    mutable std::shared_mutex mutex_;
    std::unordered_set<std::string> devices_;
};

// 每个 Service Worker 只保存有读者的设备。跨挂起点只交付不可变快照；变更时按需写时复制。
class LiveView final {
  public:
    using Snapshot = std::shared_ptr<const message::telemetry::LiveDevice>;

    void setInterests(std::shared_ptr<DeviceInterests> interests) { interests_ = std::move(interests); }

    void setWake(std::function<void()> wake) { wake_ = std::move(wake); }

    [[nodiscard]] bool subscribed(std::string_view id) const { return slots_.contains(id); }

    [[nodiscard]] std::unique_ptr<common::LiveSubscription> subscribe();
    [[nodiscard]] std::optional<std::int64_t> nextDeadline() const;
    [[nodiscard]] std::vector<std::string> expire(std::int64_t nowMs);

    void invalidate(std::span<const std::string> ids = {});
    void update(std::span<const LiveDelta> deltas, std::uint64_t generation);
    [[nodiscard]] Snapshot cached(std::string_view id) const;

    [[nodiscard]] std::uint64_t generation() const { return generation_; }

    // state 为空表示设备从未上报。
    [[nodiscard]] Snapshot restore(const persistence::LiveDirectory& row, const DeviceState* state, std::uint64_t started, std::int64_t nowMs);
    ruvia::task<message::telemetry::LiveBatch> read(ruvia::db_executor database, LayoutCache& layouts, std::span<const std::string_view> ids);

  private:
    class Subscription;

    struct Pending {
        std::int64_t lastReportAtMs{};
        std::int64_t onlineUntilMs{};
        std::map<std::string, Reading, std::less<>> points;
    };

    struct Slot {
        std::size_t subscribers{};
        std::uint64_t invalidated{};
        std::shared_ptr<message::telemetry::LiveDevice> current;
        std::unique_ptr<Pending> pending;
        std::int64_t deadline{};
    };

    using Slots = std::map<std::string, Slot, std::less<>>;
    [[nodiscard]] std::string_view retain(std::string_view id);
    void release(std::string_view id);
    void schedule(Slots::iterator it, std::int64_t deadline);

    std::shared_ptr<DeviceInterests> interests_;
    Slots slots_;
    // ID 借用 slots_ 中的键；最后一位读者离开时先删除截止项，再释放 ID。
    std::set<std::pair<std::int64_t, std::string_view>> deadlines_;
    std::uint64_t generation_{};
    std::function<void()> wake_;
};

ruvia::task<message::telemetry::LiveBatch> readLive(ruvia::web_worker_context& context, std::span<const std::string_view> ids);
[[nodiscard]] common::TelemetryPort projectionPort();

// Publishes realtime changes of the given devices; empty ids mean every device.
template <typename Redis>
ruvia::task<void> publishRealtimeChange(const Redis& redis, const service::message::RedisChannelScope& scope, std::span<const std::string> ids = {}) {
    co_await service::live::publish(redis, scope, service::message::live::topic::kDeviceRealtime, ids);
}

template <typename Redis>
ruvia::task<void> eraseDevice(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view deviceId) {
    const auto connection = service::message::collector::connectionKey(deviceId);
    const auto connectionDeadlines = persistence::DeviceConnectionDeadline::key();
    const std::array<std::string_view, 2> keys{ connection, connectionDeadlines };
    const std::array<std::string_view, 1> arguments{ deviceId };
    static const ruvia::redis_script script{ persistence::DeviceConnectionDeadline::eraseScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() != 1) {
        service::infra::redis::throwReplyError("erase device connection deadline", reply);
    }
    const std::string ids[]{ std::string(deviceId) };
    co_await publishRealtimeChange(redis, scope, ids);
}

template <typename Redis>
ruvia::task<void> expireConnections(const Redis& redis, const service::message::RedisChannelScope& scope) {
    const auto deadlines = persistence::DeviceConnectionDeadline::key();
    const auto channel = service::message::live::channel(scope, service::message::live::topic::kDeviceState);
    const std::array<std::string_view, 2> keys{
        deadlines,
        channel
    };
    const std::array<std::string_view, 1> arguments{
        service::message::collector::kConnectionPrefix
    };
    static const ruvia::redis_script script{ persistence::DeviceConnectionDeadline::expireScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() < 0) {
        service::infra::redis::throwReplyError("expire device connection deadlines", reply);
    }
}

template <typename Redis>
ruvia::task<std::optional<std::int64_t>> nextDeadline(const Redis& redis) {
    const auto entries = co_await redis.zrange_with_scores(service::message::collector::kConnectionDeadlinesKey, 0, 0);
    if (entries.empty()) {
        co_return std::nullopt;
    }
    co_return service::infra::redis::deadlineScore(entries.front().score());
}

[[nodiscard]] std::optional<std::chrono::milliseconds>
deadlineWait(std::int64_t now, std::optional<std::int64_t> deadline);

} // namespace service::telemetry::latest
