#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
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
#include "service/features/ingest/telemetry.protocol.h"
#include "service/features/live/live.processor.h"
#include "service/features/telemetry/latest/latest.entity.h"
#include "service/infra/redis/commands.h"

namespace service::telemetry::latest {

// 仅为有订阅的、已提交的实时上报生成一次。点值拥有独立存储，跨 Worker 不借用采集帧。
struct LiveDelta final {
    std::string deviceId;
    std::int64_t lastReportAtMs{};
    std::int64_t onlineUntilMs{};
    std::vector<std::pair<std::string, std::shared_ptr<const message::telemetry::LiveReading>>> points;
};

[[nodiscard]] LiveDelta makeDelta(const contract::Observation& observation);

// 每个 Service Worker 只保存有读者的设备。跨挂起点只交付不可变快照；变更时按需写时复制。
class LiveView final {
  public:
    using Snapshot = std::shared_ptr<const message::telemetry::LiveDevice>;

    void setWake(std::function<void()> wake) { wake_ = std::move(wake); }

    [[nodiscard]] bool subscribed(std::string_view id) const { return slots_.contains(id); }

    [[nodiscard]] std::unique_ptr<common::LiveSubscription> subscribe();
    [[nodiscard]] std::optional<std::int64_t> nextDeadline() const;
    [[nodiscard]] std::vector<std::string> expire(std::int64_t nowMs);

    void invalidate(std::span<const std::string> ids = {});
    void update(std::span<const LiveDelta> deltas);
    [[nodiscard]] Snapshot cached(std::string_view id) const;

    [[nodiscard]] std::uint64_t generation() const { return generation_; }

    [[nodiscard]] Snapshot restore(const persistence::LiveCheckpoint& row, std::uint64_t started, std::int64_t nowMs);
    ruvia::task<message::telemetry::LiveBatch> read(ruvia::db_executor database, std::span<const std::string_view> ids);

  private:
    class Subscription;

    struct Pending {
        std::int64_t lastReportAtMs{};
        std::int64_t onlineUntilMs{};
        std::map<std::string, std::shared_ptr<const message::telemetry::LiveReading>, std::less<>> points;
    };

    struct Slot {
        std::size_t subscribers{};
        std::uint64_t invalidated{};
        std::shared_ptr<message::telemetry::LiveDevice> current;
        std::unique_ptr<Pending> pending;
        std::int64_t deadline{};
    };

    using Slots = std::map<std::string, Slot, std::less<>>;
    void retain(std::string_view id);
    void release(std::string_view id);
    void schedule(Slots::iterator it, std::int64_t deadline);

    Slots slots_;
    // ID 借用 slots_ 中的键；最后一位读者离开时先删除截止项，再释放 ID。
    std::set<std::pair<std::int64_t, std::string_view>> deadlines_;
    std::uint64_t generation_{};
    std::function<void()> wake_;
};

std::unique_ptr<common::LiveSubscription> subscribe(ruvia::context& context);
ruvia::task<message::telemetry::LiveBatch> readLive(ruvia::context& context, std::span<const std::string_view> ids);
ruvia::task<message::telemetry::LiveBatch> readLive(ruvia::web_worker_context& context, std::span<const std::string_view> ids);
ruvia::task<void> projectDevice(ruvia::context& context, std::string_view id);
ruvia::task<void> projectProtocol(ruvia::context& context, std::string_view id);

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

std::optional<std::chrono::milliseconds>
deadlineWait(std::int64_t now, std::optional<std::int64_t> deadline);

} // namespace service::telemetry::latest
