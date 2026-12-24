#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/infra/worker/wake.h"

namespace service::telemetry {

struct Commit;

// 归属 Worker 收到的一条样本。结算一次；未结算就销毁按拒绝处理，来源不会得到确认。
class Delivery final {
  public:
    Delivery(message::ParsedDeviceMessage input, std::shared_ptr<Commit> commit, std::size_t bytes) noexcept
        : sample(std::move(input)), commit_(std::move(commit)), bytes_(bytes) {}

    Delivery(Delivery&&) noexcept = default;

    Delivery& operator=(Delivery&& other) noexcept {
        settle(false);
        sample = std::move(other.sample);
        commit_ = std::move(other.commit_);
        bytes_ = other.bytes_;
        return *this;
    }

    ~Delivery() { settle(false); }

    void settle(bool accepted) noexcept;

    [[nodiscard]] std::size_t bytes() const noexcept { return bytes_; }

    [[nodiscard]] bool awaited() const noexcept { return static_cast<bool>(commit_); }

    message::ParsedDeviceMessage sample;

  private:
    std::shared_ptr<Commit> commit_;
    std::size_t bytes_;
};

// 每个 Service Worker 一个有界信箱。任意 Worker 入箱，只有归属 Worker 取走。
// 容量按字节计，处理中的样本在 release 之前仍占用额度。
class Inbox final : public std::enable_shared_from_this<Inbox> {
  public:
    // 两类样本共用总额。轮询不能占满信箱，推送不能挤掉已经发出请求的应答。
    static constexpr std::size_t kPollBytes = 64U * 1024 * 1024;
    static constexpr std::size_t kPollReserve = kPollBytes / 4;
    static constexpr std::size_t kCapacity = 2 * kPollBytes;

    struct Backlog final {
        std::size_t samples{};
        std::size_t bytes{};
        // 从信箱由空变为非空开始计时，取走部分积压不重开窗口。
        std::chrono::steady_clock::time_point since{};
    };

    // 轮询开始前退让，留出四分之一额度给已发出请求的应答。最终准入仍由 push 判定。
    [[nodiscard]] bool deferPoll() noexcept {
        if (bytes() < kPollBytes - kPollReserve) {
            return false;
        }
        deferred_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    [[nodiscard]] std::uint64_t deferred() const noexcept { return deferred_.load(std::memory_order_relaxed); }

    // 以下只在归属 Worker 上调用。wake 须在 close 之前保持有效；close 拒绝剩余样本。
    void open(ruvia::worker_ref worker, infra::WakeLatch& wake);
    void close() noexcept;
    // 积压达到 count 时再次唤醒，用于攒批。
    void demand(std::size_t count, std::size_t bytes = kCapacity);
    [[nodiscard]] Backlog backlog() const;
    [[nodiscard]] std::vector<Delivery> take(std::size_t limit, std::size_t byteLimit = kCapacity);

    // 归属方串行处理，整批处理结束后一次释放已取出的额度。
    void release() noexcept;

    [[nodiscard]] std::size_t bytes() const noexcept { return bytes_.load(std::memory_order_relaxed); }

    [[nodiscard]] std::uint64_t rejected() const noexcept { return rejected_.load(std::memory_order_relaxed); }

  private:
    friend class Router;

    struct Input {
        message::ParsedDeviceMessage& sample;
        std::size_t bytes;
    };

    // 同一来源的一组样本一次入箱。返回未移动的尾部条数。
    [[nodiscard]] std::size_t push(std::span<const Input> inputs, const std::shared_ptr<Commit>& commit);
    void wake(const ruvia::worker_ref& worker);

    mutable std::mutex mutex_;
    std::deque<Delivery> items_;
    ruvia::worker_ref worker_;
    std::size_t demand_{ 1 };
    std::size_t byteDemand_{ kCapacity };
    std::chrono::steady_clock::time_point since_{};
    // 额度只在 mutex_ 内变更；轮询调度和停机排空只需在锁外读取总量。
    std::atomic<std::size_t> bytes_{};
    std::size_t pollBytes_{};
    std::size_t heldBytes_{};
    std::size_t heldPollBytes_{};
    std::atomic<std::uint64_t> deferred_{};
    std::atomic<std::uint64_t> rejected_{};
    infra::WakeLatch* wake_{};
};

// 推送来源等待它再向设备确认。只能在发起 Worker 上等待。
class Receipt final {
  public:
    Receipt() = default;

    explicit Receipt(std::shared_ptr<Commit> commit) noexcept : commit_(std::move(commit)) {}

    // 结果已经送达，wait 不会挂起。
    [[nodiscard]] bool ready() const noexcept;
    // 全部样本提交后返回；停机、积压超限时抛出，来源不得确认。
    [[nodiscard]] ruvia::task<void> wait(ruvia::stop_token stop = {}) const&;

  private:
    std::shared_ptr<Commit> commit_;
};

// 启动前构造，之后只读。设备归属由设备 ID 固定决定，重连不搬迁状态。
class Router final {
  public:
    explicit Router(std::vector<std::shared_ptr<Inbox>> owners) : owners_(std::move(owners)) {}

    [[nodiscard]] std::size_t ownerOf(std::string_view deviceId) const;

    // 设备归属固定。截止回调只借用目标信箱，不得比 Router 活得久。
    [[nodiscard]] auto pollGate(std::string_view deviceId) const& {
        return [target = owners_[ownerOf(deviceId)].get()] {
            return target->deferPoll();
        };
    }

    // 轮询：投递即返回未入箱条数，调用方丢弃并计数。
    [[nodiscard]] std::size_t offer(std::span<message::ParsedDeviceMessage> samples) const;

    // 推送：按调用顺序同步入箱，回执在事务提交后完成。
    [[nodiscard]] Receipt submit(const ruvia::worker_ref& origin, std::span<message::ParsedDeviceMessage> samples) const;

    // 正常停机时由装配线程调用：等已投递的样本全部提交。到期仍未完成（例如数据库不可用）返回 false。
    [[nodiscard]] bool drain(std::chrono::milliseconds limit) const;

  private:
    [[nodiscard]] std::size_t transfer(std::span<message::ParsedDeviceMessage> samples, const std::shared_ptr<Commit>& commit) const;
    std::vector<std::shared_ptr<Inbox>> owners_;
};

} // namespace service::telemetry
