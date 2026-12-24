#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <ruvia/worker_ref.h>

#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"

namespace service::live {

// Each Worker owns one hub. Only the connection driver
// controls wire state; request handlers receive the LivePort interface.
class LiveHub final : public common::LivePort, public std::enable_shared_from_this<LiveHub> {
  public:
    static constexpr std::size_t kMaxQueueDepth = 64;

    LiveHub() = default;
    LiveHub(const LiveHub&) = delete;
    LiveHub& operator=(const LiveHub&) = delete;

    [[nodiscard]] bool ready() const noexcept override { return ready_; }

    [[nodiscard]] std::shared_ptr<Watcher> watch(
        std::vector<std::string> channels,
        std::function<void(std::string_view, std::string_view)> onMessage,
        std::function<void(bool)> onStateChanged = {}
    ) override;

    [[nodiscard]] std::shared_ptr<Subscription> subscribe(
        std::vector<std::string> channels,
        std::optional<std::string> sessionChannel,
        std::string userId,
        std::string sessionId,
        std::function<void()> wake
    ) override;

    void configureChannels(std::string authRevoke, const std::vector<std::string>& staticChannels = {});
    void setAuthRevoke(std::function<void(std::string_view, std::string_view)> callback);
    // Also called during RAII unregistration; the control wake must not throw.
    void setControlNotify(std::function<void()> callback);

    [[nodiscard]] std::vector<std::string> beginConnection();
    void takePendingControl(std::vector<std::string>& toSubscribe, std::vector<std::string>& toUnsubscribe);
    void onChannelConfirmed(std::string_view channel);
    void onChannelUnsubscribed(std::string_view channel);
    void onSubscriptionReady(bool recovered);
    void onSubscriptionLost();
    void dispatch(std::string_view channel, std::string_view payload);
    // 本地提交已更新该 Worker 的快照，只通知 SSE，不触发配置失效。
    void notifySubscribers(std::string_view channel, std::string_view payload);
    // Register before accepting subscriptions. Other Workers read only the count.
    [[nodiscard]] std::shared_ptr<const std::atomic_size_t> trackSubscribers(std::string channel);

  private:
    struct StringHash final {
        using is_transparent = void;

        [[nodiscard]] std::size_t operator()(std::string_view value) const noexcept {
            return std::hash<std::string_view>{}(value);
        }
    };

    enum class WireState : std::uint8_t {
        Idle,
        Subscribing,
        Subscribed,
        Unsubscribing,
    };

    struct ChannelWatcher;
    struct Subscriber;

    [[nodiscard]] bool isChannelConfirmed(std::string_view channel) const noexcept;
    void unregisterWatcher(const std::vector<std::string>& channels) noexcept;

    bool ready_{ false };
    std::string authRevokeChannel_;
    std::unordered_set<std::string, StringHash, std::equal_to<>> staticChannels_;
    std::unordered_set<std::string, StringHash, std::equal_to<>> confirmedStatic_;
    std::unordered_map<std::string, WireState, StringHash, std::equal_to<>> dynamicChannels_;
    std::function<void(std::string_view, std::string_view)> onAuthRevoke_;
    std::function<void()> onControlChanged_;
    std::unordered_map<std::string, std::shared_ptr<std::atomic_size_t>> trackedChannels_;
    std::vector<std::weak_ptr<Subscriber>> subscribers_;
    std::vector<std::weak_ptr<ChannelWatcher>> watchers_;
    std::unordered_map<std::string, std::vector<std::weak_ptr<ChannelWatcher>>, StringHash, std::equal_to<>> watchersByChannel_;
    std::vector<std::weak_ptr<Subscriber>> subscriberSnapshot_;
    std::vector<std::weak_ptr<ChannelWatcher>> watcherSnapshot_;
};

// 合并不同接入点的变更。每个有读者的 Worker 至多有一个唤醒在途。
class LocalChanges final : public std::enable_shared_from_this<LocalChanges> {
  public:
    LocalChanges(ruvia::worker_ref worker, const std::shared_ptr<LiveHub>& hub, const message::RedisChannelScope& scope);
    void notify(std::string_view topic, std::string_view ids);

  private:
    struct Channel {
        std::string name;
        std::shared_ptr<const std::atomic_size_t> readers;
    };

    ruvia::worker_ref worker_;
    std::weak_ptr<LiveHub> hub_;
    std::map<std::string_view, Channel, std::less<>> channels_;
    std::mutex mutex_;
    message::live::ChangeSet pending_;
};

} // namespace service::live
