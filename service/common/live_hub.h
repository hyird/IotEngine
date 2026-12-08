#pragma once

#include <algorithm>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/message_live.h"

namespace service::common {

// Worker-local Pub/Sub fanout hub. All methods run strictly on the owning
// Service Worker thread; no mutexes or cross-worker references are used.
class LiveHub final : public std::enable_shared_from_this<LiveHub> {
  public:
    static constexpr std::size_t kMaxQueueDepth = 64;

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

    void configureChannels(std::string outboxNotify, std::string authRevoke) {
        outboxNotifyChannel_ = std::move(outboxNotify);
        authRevokeChannel_ = std::move(authRevoke);
    }

    [[nodiscard]] bool ready() const noexcept { return ready_; }

    [[nodiscard]] std::size_t subscriberCount() const noexcept { return subscribers_.size(); }

    void setOutboxNotify(std::function<void()> callback) {
        onOutboxNotify_ = std::move(callback);
    }

    void setAuthRevoke(std::function<void(std::string_view, std::string_view)> callback) {
        onAuthRevoke_ = std::move(callback);
    }

    void onSubscriptionReady(bool recovered) {
        ready_ = true;
        const auto snapshot = subscribers_;
        for (auto* subscriber : snapshot) {
            if (recovered) {
                subscriber->markOverflow();
            } else {
                subscriber->notifyWake();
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
        const auto snapshot = subscribers_;
        for (auto* subscriber : snapshot) {
            subscriber->markOverflow();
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
        const auto snapshot = subscribers_;
        for (auto* subscriber : snapshot) {
            subscriber->acceptMessage(channel, payload);
        }
    }

  private:
    void registerSubscriber(Subscriber* subscriber) {
        subscribers_.push_back(subscriber);
    }

    void unregisterSubscriber(Subscriber* subscriber) noexcept {
        std::erase(subscribers_, subscriber);
    }

    bool ready_{ false };
    std::string outboxNotifyChannel_;
    std::string authRevokeChannel_;
    std::function<void()> onOutboxNotify_;
    std::function<void(std::string_view, std::string_view)> onAuthRevoke_;
    std::vector<Subscriber*> subscribers_;
};

} // namespace service::common
