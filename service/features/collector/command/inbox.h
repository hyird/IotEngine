#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <deque>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_scalars.h>
#include <ruvia/worker_ref.h>

#include "service/common/collector/protocol_task.h"
#include "service/infra/worker/wake.h"

namespace service::collector {

// 只有跨 Worker 入队和在途容量是共享的。回执及其重试只在接入 Worker 上处理。
class Commands final {
  public:
    explicit Commands(std::size_t count) : targets_(count) {}

    void bind(std::size_t index, ruvia::worker_ref worker, std::weak_ptr<infra::WakeLatch> wake);
    void unbind(std::size_t index);
    // 空原因表示准入成功。失败时调用方仍持有任务。
    [[nodiscard]] std::string_view enqueue(std::size_t index, bool high, message::ProtocolTask&& task, std::size_t maximum);
    [[nodiscard]] std::vector<message::ProtocolTask> take(std::size_t index, bool high, std::size_t count);
    void complete(std::size_t index, message::ProtocolTask&& task, bool success, std::string_view reason);
    void settled(std::span<const message::CommandResult> results);

    class Signal final {
      public:
        [[nodiscard]] std::shared_ptr<infra::WakeLatch> listen(const ruvia::worker_ref& worker);
        void notify();

      private:
        std::weak_ptr<infra::WakeLatch> wake_;
        bool pending_{};
    };

    using Time = std::chrono::steady_clock::time_point;

    // 每台设备只留最早的本地唤醒。取出后不占位，挂起期间的新通知不能被
    // 旧批的成功、退避或更晚的数据库截止覆盖。
    class DeviceSchedule final {
      public:
        [[nodiscard]] std::shared_ptr<infra::WakeLatch> listen(const ruvia::worker_ref& worker) { return signal_.listen(worker); }

        void request(ruvia::uuid device, Time at = std::chrono::steady_clock::now());
        [[nodiscard]] std::optional<Time> next() const;
        [[nodiscard]] std::span<const ruvia::uuid> take(Time now, std::span<ruvia::uuid> storage);

      private:
        Signal signal_;
        std::multimap<Time, ruvia::uuid> ordered_;
        std::map<ruvia::uuid, decltype(ordered_)::iterator> devices_;
    };

    struct Verification {
        std::string ids;
        std::string idempotencyLock;
        bool discard{};
    };

    // 引用只借给对应 Worker。运行根重启时未结算的回执仍占用原来的名额。
    struct Local final {
        DeviceSchedule dispatch;
        DeviceSchedule expiry;
        Signal receipts;
        Signal verify;
        std::multimap<Time, Verification> uncertain;

        void recheck(Verification verification);
        [[nodiscard]] std::vector<message::CommandResult> takeResults(Time now);
        void retry(std::vector<message::CommandResult>&& results, Time now);
        [[nodiscard]] std::optional<Time> nextRetry() const;

      private:
        friend class Commands;
        std::list<message::CommandResult> pending_;
        std::map<std::string, Time, std::less<>> retry_;
        bool preferFresh_{};
    };

    Local& local(std::size_t index) { return targets_.at(index).local; }

    [[nodiscard]] bool recover();

  private:
    struct Receiver {
        ruvia::worker_ref worker;
        std::weak_ptr<infra::WakeLatch> wake;
        void notify() const;
    };

    struct Target {
        Receiver receiver;
        std::array<std::deque<message::ProtocolTask>, 2> queues;
        Local local;
    };

    std::mutex mutex_;
    std::vector<Target> targets_;
    bool recover_{ true };
    // 接受时就为回执占位，取出命令、协议等待以及数据库失败重试都不能腾出名额。
    std::size_t reserved_{};
    std::size_t bytes_{};
};

} // namespace service::collector
