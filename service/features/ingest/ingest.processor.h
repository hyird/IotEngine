#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>

#include "service/common/telemetry/parsed.message.h"
#include "service/infra/worker/wake.h"

namespace service::telemetry {

// 同一上报可以跨多个批次；全部结算后才允许确认。默认回执表示无需提交。
class Receipt final {
  public:
    [[nodiscard]] bool ready() const noexcept { return !pending_ || !pending_->remaining; }

    // 同一时刻只由本 Worker 的一个会话等待。取消等待不改变最终提交结果。
    [[nodiscard]] ruvia::task<void> wait(ruvia::stop_token stop = {}) const { return waitFor(pending_, std::move(stop)); }

  private:
    friend class Buffer;
    friend class Delivery;

    struct Pending final {
        std::size_t remaining{};
        bool rejected{};
        infra::WakeLatch* waiter{};
    };

    static ruvia::task<void> waitFor(std::shared_ptr<Pending> pending, ruvia::stop_token stop);
    std::shared_ptr<Pending> pending_;
};

// 一条样本只结算一次；未结算就销毁按拒绝处理。
class Delivery final {
  public:
    Delivery(message::ParsedDeviceMessage&& input, const Receipt& receipt, std::size_t bytes) noexcept
        : sample(std::move(input)), pending_(receipt.pending_), bytes_(bytes) {}

    Delivery(Delivery&&) noexcept = default;

    Delivery& operator=(Delivery&& other) noexcept {
        settle(false);
        sample = std::move(other.sample);
        pending_ = std::move(other.pending_);
        bytes_ = other.bytes_;
        return *this;
    }

    ~Delivery() { settle(false); }

    void settle(bool accepted) noexcept;

    [[nodiscard]] std::size_t bytes() const noexcept { return bytes_; }

    [[nodiscard]] bool awaited() const noexcept { return static_cast<bool>(pending_); }

    message::ParsedDeviceMessage sample;

  private:
    std::shared_ptr<Receipt::Pending> pending_;
    std::size_t bytes_;
};

// 只在登记、交接和配置变化时访问。目录不持有样本、连接或提交结果。
class WriteDirectory final {
  public:
    // 空范围表示所有已有归属，不为尚未接入的设备保存失效标记。
    void invalidate(std::string_view csvIds);

  private:
    friend class Buffer;
    enum class Action { Retire,
                        Review,
                        Invalidate };
    using Notify = std::function<void(Action, const std::string&)>;

    struct Target {
        ruvia::worker_ref worker;
        std::weak_ptr<Notify> notify;
        void send(Action action, const std::string& device) const;
    };

    struct Waiter {
        ruvia::worker_ref worker;
        std::weak_ptr<infra::WakeLatch> wake;
        ruvia::stop_token stop;
        void resume() const;
    };

    struct Entry {
        Target owner;
        std::vector<Waiter> waiting;
        // 旧方排空后只放行队首。即使连接此时取消，也由其 Worker 接下恢复责任。
        bool granted{};
    };

    struct StringHash final {
        using is_transparent = void;

        std::size_t operator()(std::string_view value) const noexcept { return std::hash<std::string_view>{}(value); }
    };

    std::mutex mutex_;
    std::unordered_map<std::string, Entry, StringHash, std::equal_to<>> entries_;
};

// 连接、采集和提交共用本 Worker 的缓冲。取走样本不会释放容量，在途批次也计费。
class Buffer final {
  public:
    static constexpr std::size_t kPollBytes = 64U * 1024 * 1024;
    static constexpr std::size_t kPollReserve = kPollBytes / 4;
    static constexpr std::size_t kCapacity = 2 * kPollBytes;

    struct Backlog final {
        std::size_t samples{};
        std::size_t bytes{};
        // 从空变为非空开始计时，取走部分积压不重开窗口。
        std::chrono::steady_clock::time_point since{};
    };

    Buffer() = default;
    Buffer(const Buffer&) = delete;
    Buffer& operator=(const Buffer&) = delete;

    ~Buffer() { close(); }

    using DeviceAction = std::function<void(const std::string&)>;

    struct Hooks {
        DeviceAction takeover;
        DeviceAction invalidate;
        DeviceAction forget;
    };

    // wake 借用至 close。关闭时拒绝排队样本；在途批次仍由提交方结算、释放。
    void open(infra::WakeLatch& wake, std::shared_ptr<WriteDirectory> directory, DeviceAction review = {}, Hooks hooks = {});

    void close() noexcept;

    // 普通上报只查本地集合。仅换连接的接入协程等待，两个 Worker 可同时排空，不相互等待。
    [[nodiscard]] bool claim(const std::string& device);
    // 规则变化：无归属则就地接手，否则只通知当前归属方重算截止。
    void review(const std::string& device);
    [[nodiscard]] ruvia::task<void> waitForTurn(const std::string& device, ruvia::stop_token stop);
    // 只移交已排空的设备。没有绑定 forget 的调用方在消费边界显式完成移交。
    void retireReady(const DeviceAction& forget);

    void demand(std::size_t count, std::size_t bytes = kCapacity) noexcept {
        demand_ = count;
        byteDemand_ = bytes;
    }

    [[nodiscard]] Backlog backlog() const noexcept { return { .samples = items_.size(), .bytes = bytes_ - heldBytes_ - delayedBytes_, .since = since_ }; }

    [[nodiscard]] std::vector<Delivery> take(std::size_t limit, std::size_t byteLimit = kCapacity);
    // 策略切换暂留的交付继续计费、阻止设备交接，但不参与攒批或触发空转。
    void defer(Delivery&& delivery);
    void resume();
    // 纯到期批次也有写入责任。拆批时按实际结算的设备释放写入权，整批结束再归还容量。
    void holdDeadline(const std::string& device);
    void finished(const std::string& device, std::size_t samples);
    void release() noexcept;

    // 轮询开始前退让，留出四分之一额度给已发出请求的应答。
    [[nodiscard]] bool deferPoll() noexcept {
        if (bytes_ < kPollBytes - kPollReserve) {
            return false;
        }
        ++deferred_;
        return true;
    }

    [[nodiscard]] std::size_t bytes() const noexcept { return bytes_; }

    [[nodiscard]] std::uint64_t deferred() const noexcept { return deferred_; }

    [[nodiscard]] std::uint64_t rejected() const noexcept { return rejected_; }

    // 轮询：返回未移动的尾部条数。推送：任何一条被拒绝都不能确认整包。
    [[nodiscard]] std::size_t offer(std::span<message::ParsedDeviceMessage> samples) { return push(samples, {}); }

    [[nodiscard]] Receipt submit(std::span<message::ParsedDeviceMessage> samples);

  private:
    std::size_t push(std::span<message::ParsedDeviceMessage> samples, const Receipt& receipt);

    struct Device {
        std::size_t queued{};
        std::size_t held{};
        std::size_t slot{};
        bool deadline{};
        bool retiring{};

        [[nodiscard]] bool busy() const noexcept { return queued || held || deadline; }
    };

    struct StringHash final {
        using is_transparent = void;

        std::size_t operator()(std::string_view value) const noexcept { return std::hash<std::string_view>{}(value); }
    };

    using Devices = std::unordered_map<std::string, Device, StringHash, std::equal_to<>>;
    void retire(const std::string& device, Device& state, const DeviceAction& forget);

    std::shared_ptr<WriteDirectory> directory_;
    std::shared_ptr<WriteDirectory::Notify> notify_;
    Hooks hooks_;
    Devices owned_;
    std::vector<std::string> retiring_;
    // 节点地址不随 rehash 改变；设备结束在途计费后从此表摘除，才能移交。
    std::vector<Devices::value_type*> held_;
    std::deque<Delivery> items_;
    std::deque<Delivery> delayed_;
    std::size_t delayedBytes_{};
    std::chrono::steady_clock::time_point delayedSince_{};
    infra::WakeLatch* wake_{};
    std::size_t demand_{ 1 };
    std::size_t byteDemand_{ kCapacity };
    std::chrono::steady_clock::time_point since_{};
    std::size_t bytes_{};
    std::size_t pollBytes_{};
    std::size_t heldBytes_{};
    std::size_t heldPollBytes_{};
    std::uint64_t deferred_{};
    std::uint64_t rejected_{};
};

} // namespace service::telemetry
