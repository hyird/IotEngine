#pragma once

#include <algorithm>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "service/common/message_live.h"

namespace service::common {

// Worker-local Redis Pub/Sub multiplexer. All methods run strictly on the owning
// Service Worker thread; no mutexes or cross-worker references are used.
class LiveHub final : public std::enable_shared_from_this<LiveHub> {
  public:
    static constexpr std::size_t kMaxQueueDepth = 64;

    struct StringHash final {
        using is_transparent = void;

        [[nodiscard]] std::size_t operator()(std::string_view value) const noexcept {
            return std::hash<std::string_view>{}(value);
        }
    };

    // Dynamic exact-channel watcher multiplexed onto this Worker's single
    // Pub/Sub connection. Non-static channels are ref-counted and subscribed
    // incrementally; onStateChanged(true) fires once all watched channels are
    // confirmed (including after every reconnect).
    class ChannelWatcher final {
      public:
        ChannelWatcher(
            std::shared_ptr<LiveHub> hub,
            std::vector<std::string> channels,
            std::function<void(std::string_view, std::string_view)> onMessage,
            std::function<void(bool)> onStateChanged = {}
        ) : hub_(std::move(hub)),
            channels_(std::move(channels)),
            onMessage_(std::move(onMessage)),
            onStateChanged_(std::move(onStateChanged)) {
            std::sort(channels_.begin(), channels_.end());
            channels_.erase(std::unique(channels_.begin(), channels_.end()), channels_.end());
            if (const auto locked = hub_.lock()) {
                locked->registerWatcher(this);
            }
        }

        ChannelWatcher(const ChannelWatcher&) = delete;
        ChannelWatcher& operator=(const ChannelWatcher&) = delete;
        ChannelWatcher(ChannelWatcher&&) = delete;
        ChannelWatcher& operator=(ChannelWatcher&&) = delete;

        ~ChannelWatcher() {
            if (const auto locked = hub_.lock()) {
                locked->unregisterWatcher(this);
            }
        }

        [[nodiscard]] bool confirmed() const noexcept {
            const auto locked = hub_.lock();
            if (!locked || !locked->ready()) {
                return false;
            }
            for (const auto& channel : channels_) {
                if (!locked->isChannelConfirmed(channel)) {
                    return false;
                }
            }
            return true;
        }

      private:
        friend class LiveHub;

        std::weak_ptr<LiveHub> hub_;
        std::vector<std::string> channels_;
        std::function<void(std::string_view, std::string_view)> onMessage_;
        std::function<void(bool)> onStateChanged_;
        bool wasConfirmed_{ false };
    };

    class Subscriber final {
      public:
        Subscriber(
            std::shared_ptr<LiveHub> hub,
            std::vector<std::string> channels,
            std::optional<std::string> sessionChannel,
            std::string userId,
            std::string sessionId,
            std::function<void()> wake
        ) : hub_(std::move(hub)),
            channels_(std::move(channels)),
            sessionChannel_(std::move(sessionChannel)),
            userId_(std::move(userId)),
            sessionId_(std::move(sessionId)),
            wake_(std::move(wake)) {
            if (const auto locked = hub_.lock()) {
                locked->registerSubscriber(this);
            }
        }

        Subscriber(const Subscriber&) = delete;
        Subscriber& operator=(const Subscriber&) = delete;
        Subscriber(Subscriber&&) = delete;
        Subscriber& operator=(Subscriber&&) = delete;

        ~Subscriber() {
            if (const auto locked = hub_.lock()) {
                locked->unregisterSubscriber(this);
            }
        }

        [[nodiscard]] bool hasPending() const noexcept {
            return !queue_.empty() || overflowed_ || scopeChanged_ || revoked_;
        }

        [[nodiscard]] bool revoked() const noexcept { return revoked_; }

        [[nodiscard]] bool consumeOverflow() noexcept {
            return std::exchange(overflowed_, false);
        }

        [[nodiscard]] bool consumeScopeChanged() noexcept {
            return std::exchange(scopeChanged_, false);
        }

        [[nodiscard]] std::deque<std::pair<std::string, std::string>> drain() {
            std::deque<std::pair<std::string, std::string>> drained;
            drained.swap(queue_);
            return drained;
        }

      private:
        friend class LiveHub;

        bool watchesChannel(std::string_view channel) const noexcept {
            return std::find(channels_.begin(), channels_.end(), channel) != channels_.end();
        }

        void acceptMessage(std::string_view channel, std::string_view payload) {
            if (sessionChannel_ && channel == *sessionChannel_) {
                scopeChanged_ = true;
                if (wake_) {
                    wake_();
                }
                return;
            }
            if (!watchesChannel(channel)) {
                return;
            }
            if (queue_.size() >= kMaxQueueDepth) {
                queue_.clear();
                overflowed_ = true;
            } else if (!overflowed_) {
                queue_.emplace_back(std::string(channel), std::string(payload));
            }
            if (wake_) {
                wake_();
            }
        }

        void markOverflow() {
            queue_.clear();
            overflowed_ = true;
            if (wake_) {
                wake_();
            }
        }

        void markRevoked() {
            revoked_ = true;
            if (wake_) {
                wake_();
            }
        }

        void notifyWake() {
            if (wake_) {
                wake_();
            }
        }

        std::weak_ptr<LiveHub> hub_;
        std::vector<std::string> channels_;
        std::optional<std::string> sessionChannel_;
        std::string userId_;
        std::string sessionId_;
        std::function<void()> wake_;
        std::deque<std::pair<std::string, std::string>> queue_;
        bool overflowed_{ false };
        bool scopeChanged_{ false };
        bool revoked_{ false };
    };

    void configureChannels(
        std::string outboxNotify,
        std::string authRevoke,
        const std::vector<std::string>& staticChannels = {}
    ) {
        outboxNotifyChannel_ = std::move(outboxNotify);
        authRevokeChannel_ = std::move(authRevoke);
        staticChannels_.clear();
        for (const auto& channel : staticChannels) {
            staticChannels_.insert(channel);
            // Any dynamic channel promoted to static no longer needs ref-count subscribe/unsubscribe.
            dynamicChannels_.erase(channel);
        }
    }

    [[nodiscard]] bool ready() const noexcept { return ready_; }

    [[nodiscard]] bool isChannelConfirmed(std::string_view channel) const noexcept {
        if (staticChannels_.contains(channel)) {
            return confirmedStatic_.contains(channel);
        }
        const auto found = dynamicChannels_.find(channel);
        return found != dynamicChannels_.end() && found->second.wire == WireState::Subscribed;
    }

    [[nodiscard]] std::size_t subscriberCount() const noexcept { return subscribers_.size(); }

    void setOutboxNotify(std::function<void()> callback) {
        onOutboxNotify_ = std::move(callback);
    }

    void setAuthRevoke(std::function<void(std::string_view, std::string_view)> callback) {
        onAuthRevoke_ = std::move(callback);
    }

    void setControlNotify(std::function<void()> callback) {
        onControlChanged_ = std::move(callback);
    }

    // Called at connection establishment: collects all active dynamic channels
    // so they are subscribed in the initial handshake and marks them in-flight
    // (Subscribing) so takePendingControl never emits duplicate SUBSCRIBE commands.
    [[nodiscard]] std::vector<std::string> beginConnection() {
        ready_ = false;
        confirmedStatic_.clear();
        std::vector<std::string> active;
        active.reserve(dynamicChannels_.size());
        for (auto it = dynamicChannels_.begin(); it != dynamicChannels_.end();) {
            if (it->second.refCount == 0 || staticChannels_.contains(it->first)) {
                it = dynamicChannels_.erase(it);
                continue;
            }
            it->second.wire = WireState::Subscribing;
            active.push_back(it->first);
            ++it;
        }
        return active;
    }

    // Single in-flight command invariant per dynamic channel: a channel never has
    // overlapping SUBSCRIBE and UNSUBSCRIBE frames on the wire simultaneously.
    void takePendingControl(std::vector<std::string>& toSubscribe, std::vector<std::string>& toUnsubscribe) {
        toSubscribe.clear();
        toUnsubscribe.clear();
        for (auto& [channel, state] : dynamicChannels_) {
            if (state.refCount > 0 && state.wire == WireState::Idle) {
                state.wire = WireState::Subscribing;
                toSubscribe.push_back(channel);
            } else if (state.refCount == 0 && state.wire == WireState::Subscribed) {
                state.wire = WireState::Unsubscribing;
                toUnsubscribe.push_back(channel);
            }
        }
    }

    void onChannelConfirmed(std::string_view channel) {
        if (staticChannels_.contains(channel)) {
            confirmedStatic_.emplace(channel);
            notifyWatchersConfirmed(channel);
            return;
        }
        const auto found = dynamicChannels_.find(channel);
        if (found == dynamicChannels_.end() || found->second.wire != WireState::Subscribing) {
            return;
        }
        found->second.wire = WireState::Subscribed;
        if (found->second.refCount == 0) {
            // Watcher departed while SUBSCRIBE was in flight; schedule UNSUBSCRIBE now.
            if (onControlChanged_) {
                onControlChanged_();
            }
            return;
        }
        notifyWatchersConfirmed(channel);
    }

    void onChannelUnsubscribed(std::string_view channel) {
        const auto found = dynamicChannels_.find(channel);
        if (found == dynamicChannels_.end() || found->second.wire != WireState::Unsubscribing) {
            return;
        }
        if (found->second.refCount == 0) {
            dynamicChannels_.erase(found);
            return;
        }
        // A new watcher arrived while UNSUBSCRIBE was in flight; re-subscribe cleanly.
        found->second.wire = WireState::Idle;
        if (onControlChanged_) {
            onControlChanged_();
        }
    }

    void onSubscriptionReady(bool recovered) {
        ready_ = true;
        const auto subSnapshot = subscribers_;
        for (auto* subscriber : subSnapshot) {
            if (recovered) {
                subscriber->markOverflow();
            } else {
                subscriber->notifyWake();
            }
        }
        const auto watcherSnapshot = watchers_;
        for (auto* watcher : watcherSnapshot) {
            if (watcher->confirmed()) {
                const bool notify = recovered || !watcher->wasConfirmed_;
                watcher->wasConfirmed_ = true;
                if (notify && watcher->onStateChanged_) {
                    watcher->onStateChanged_(true);
                }
            }
        }
        if (recovered) {
            if (onOutboxNotify_) {
                onOutboxNotify_();
            }
            if (onAuthRevoke_) {
                onAuthRevoke_("invalidate", {});
            }
        }
    }

    void onSubscriptionLost() {
        ready_ = false;
        confirmedStatic_.clear();
        for (auto it = dynamicChannels_.begin(); it != dynamicChannels_.end();) {
            if (it->second.refCount == 0) {
                it = dynamicChannels_.erase(it);
            } else {
                it->second.wire = WireState::Idle;
                ++it;
            }
        }
        const auto subSnapshot = subscribers_;
        for (auto* subscriber : subSnapshot) {
            subscriber->markOverflow();
        }
        const auto watcherSnapshot = watchers_;
        for (auto* watcher : watcherSnapshot) {
            if (std::exchange(watcher->wasConfirmed_, false) && watcher->onStateChanged_) {
                watcher->onStateChanged_(false);
            }
        }
    }

    void dispatch(std::string_view channel, std::string_view payload) {
        if (!outboxNotifyChannel_.empty() && channel == outboxNotifyChannel_) {
            if (onOutboxNotify_) {
                onOutboxNotify_();
            }
            return;
        }
        if (!authRevokeChannel_.empty() && channel == authRevokeChannel_) {
            const auto event = service::message::live::decodeAuthRevoke(payload);
            if (onAuthRevoke_) {
                onAuthRevoke_(event.kind, event.targetId);
            }
            const auto snapshot = subscribers_;
            for (auto* subscriber : snapshot) {
                const bool match = event.kind == "all" ||
                    (event.kind == "user" && !subscriber->userId_.empty() && subscriber->userId_ == event.targetId) ||
                    (event.kind == "session" && !subscriber->sessionId_.empty() && subscriber->sessionId_ == event.targetId);
                if (match) {
                    subscriber->markRevoked();
                }
            }
            return;
        }
        if (const auto found = watchersByChannel_.find(channel); found != watchersByChannel_.end()) {
            const auto snapshot = found->second;
            for (auto* watcher : snapshot) {
                if (watcher->onMessage_) {
                    watcher->onMessage_(channel, payload);
                }
            }
        }
        const auto snapshot = subscribers_;
        for (auto* subscriber : snapshot) {
            subscriber->acceptMessage(channel, payload);
        }
    }

  private:
    enum class WireState : std::uint8_t {
        Idle,
        Subscribing,
        Subscribed,
        Unsubscribing,
    };

    struct DynamicChannel final {
        std::size_t refCount{ 0 };
        WireState wire{ WireState::Idle };
    };

    void notifyWatchersConfirmed(std::string_view channel) {
        if (!ready_) {
            return;
        }
        const auto found = watchersByChannel_.find(channel);
        if (found == watchersByChannel_.end()) {
            return;
        }
        const auto snapshot = found->second;
        for (auto* watcher : snapshot) {
            if (!watcher->wasConfirmed_ && watcher->confirmed()) {
                watcher->wasConfirmed_ = true;
                if (watcher->onStateChanged_) {
                    watcher->onStateChanged_(true);
                }
            }
        }
    }

    void registerWatcher(ChannelWatcher* watcher) {
        watchers_.push_back(watcher);
        bool controlChanged = false;
        for (const auto& channel : watcher->channels_) {
            watchersByChannel_[channel].push_back(watcher);
            if (staticChannels_.contains(channel)) {
                continue;
            }
            auto& entry = dynamicChannels_[channel];
            ++entry.refCount;
            if (entry.wire == WireState::Idle) {
                controlChanged = true;
            }
        }
        watcher->wasConfirmed_ = watcher->confirmed();
        if (controlChanged && onControlChanged_) {
            onControlChanged_();
        }
    }

    void unregisterWatcher(ChannelWatcher* watcher) noexcept {
        std::erase(watchers_, watcher);
        bool controlChanged = false;
        for (const auto& channel : watcher->channels_) {
            if (const auto it = watchersByChannel_.find(channel); it != watchersByChannel_.end()) {
                std::erase(it->second, watcher);
                if (it->second.empty()) {
                    watchersByChannel_.erase(it);
                }
            }
            if (staticChannels_.contains(channel)) {
                continue;
            }
            if (const auto found = dynamicChannels_.find(channel); found != dynamicChannels_.end()) {
                if (found->second.refCount > 0 && --found->second.refCount == 0) {
                    if (found->second.wire == WireState::Idle) {
                        dynamicChannels_.erase(found);
                    } else if (found->second.wire == WireState::Subscribed) {
                        // Keep wire == Subscribed until takePendingControl emits UNSUBSCRIBE,
                        // so an immediate re-registration retains confirmation without wire churn.
                        controlChanged = true;
                    }
                }
            }
        }
        if (controlChanged && onControlChanged_) {
            try {
                onControlChanged_();
            } catch (...) {
            }
        }
    }

    void registerSubscriber(Subscriber* subscriber) {
        subscribers_.push_back(subscriber);
    }

    void unregisterSubscriber(Subscriber* subscriber) noexcept {
        std::erase(subscribers_, subscriber);
    }

    bool ready_{ false };
    std::string outboxNotifyChannel_;
    std::string authRevokeChannel_;
    std::unordered_set<std::string, StringHash, std::equal_to<>> staticChannels_;
    std::unordered_set<std::string, StringHash, std::equal_to<>> confirmedStatic_;
    std::unordered_map<std::string, DynamicChannel, StringHash, std::equal_to<>> dynamicChannels_;
    std::function<void()> onOutboxNotify_;
    std::function<void(std::string_view, std::string_view)> onAuthRevoke_;
    std::function<void()> onControlChanged_;
    std::vector<Subscriber*> subscribers_;
    std::vector<ChannelWatcher*> watchers_;
    std::unordered_map<std::string, std::vector<ChannelWatcher*>, StringHash, std::equal_to<>> watchersByChannel_;
};

} // namespace service::common
