#include "service/features/live/hub/hub.processor.h"

#include <algorithm>
#include <utility>

#include "service/common/live/live.message.h"

namespace service::live {
namespace {

// A callback may release itself or another registration, or register a new
// listener. Pin only the current listener and reuse the snapshot's capacity.
// Nested dispatch appends its own snapshot without invalidating outer indices.
template <typename T, typename Notify>
void visit(const std::vector<std::weak_ptr<T>>& listeners, std::vector<std::weak_ptr<T>>& snapshot, Notify notify) {
    const auto first = snapshot.size();
    const auto end = first + listeners.size();
    snapshot.insert(snapshot.end(), listeners.begin(), listeners.end());

    struct Restore final {
        std::vector<std::weak_ptr<T>>& slots;
        std::size_t size;

        ~Restore() { slots.resize(size); }
    } restore{ snapshot, first };

    for (auto index = first; index < end; ++index) {
        if (const auto listener = snapshot[index].lock()) {
            notify(*listener);
        }
    }
}

template <typename T>
void removeExpired(std::vector<std::weak_ptr<T>>& listeners) {
    std::erase_if(listeners, [](const auto& listener) {
        return listener.expired();
    });
}

} // namespace

struct LiveHub::ChannelWatcher final : Watcher {
    std::weak_ptr<LiveHub> hub;
    std::vector<std::string> channels;
    std::function<void(std::string_view, std::string_view)> onMessage;
    std::function<void(bool)> onStateChanged;
    bool wasConfirmed{};

    ~ChannelWatcher() override {
        if (const auto owner = hub.lock()) {
            owner->unregisterWatcher(channels);
        }
    }

    [[nodiscard]] bool confirmed() const noexcept override {
        const auto owner = hub.lock();
        return owner && owner->ready() && std::ranges::all_of(channels, [&owner](const auto& channel) {
                   return owner->isChannelConfirmed(channel);
               });
    }

    void confirm(bool recovered) {
        if ((recovered || !wasConfirmed) && confirmed()) {
            wasConfirmed = true;
            if (onStateChanged) {
                onStateChanged(true);
            }
        }
    }
};

struct LiveHub::Subscriber final : Subscription {
    std::weak_ptr<LiveHub> hub;
    std::vector<std::string> channels;
    std::optional<std::string> sessionChannel;
    std::string userId;
    std::string sessionId;
    std::function<void()> wake;
    std::vector<std::pair<std::string, std::string>> queue;
    bool overflowed{};
    bool scopeChanged{};
    bool isRevoked{};
    std::vector<std::shared_ptr<std::atomic_size_t>> readers;

    void untrack() noexcept {
        for (const auto& count : readers) {
            --*count;
        }
        readers.clear();
    }

    ~Subscriber() override {
        untrack();
        if (const auto owner = hub.lock()) {
            removeExpired(owner->subscribers_);
        }
    }

    [[nodiscard]] bool revoked() const noexcept override { return isRevoked; }

    [[nodiscard]] bool consumeOverflow() noexcept override { return std::exchange(overflowed, false); }

    [[nodiscard]] bool consumeScopeChanged() noexcept override { return std::exchange(scopeChanged, false); }

    [[nodiscard]] std::vector<std::pair<std::string, std::string>> drain() override {
        return std::exchange(queue, {});
    }

    void acceptMessage(std::string_view channel, std::string_view payload) {
        if (isRevoked) {
            return;
        }
        if (sessionChannel && channel == *sessionChannel) {
            scopeChanged = true;
        } else if (std::ranges::find(channels, channel) == channels.end()) {
            return;
        } else if (queue.size() >= kMaxQueueDepth) {
            markOverflow();
            return;
        } else if (!overflowed) {
            queue.emplace_back(channel, payload);
        }
        notify();
    }

    void markOverflow() {
        queue.clear();
        overflowed = true;
        notify();
    }

    void notify() {
        if (wake) {
            wake();
        }
    }
};

std::shared_ptr<common::LivePort::Watcher> LiveHub::watch(
    std::vector<std::string> channels,
    std::function<void(std::string_view, std::string_view)> onMessage,
    std::function<void(bool)> onStateChanged
) {
    std::ranges::sort(channels);
    channels.erase(std::unique(channels.begin(), channels.end()), channels.end());
    auto watcher = std::make_shared<ChannelWatcher>();
    watcher->hub = shared_from_this();
    watcher->channels = std::move(channels);
    watcher->onMessage = std::move(onMessage);
    watcher->onStateChanged = std::move(onStateChanged);
    watchers_.push_back(watcher);
    bool controlChanged = false;
    for (const auto& channel : watcher->channels) {
        watchersByChannel_[channel].push_back(watcher);
        if (!staticChannels_.contains(channel) && dynamicChannels_[channel] == WireState::Idle) {
            controlChanged = true;
        }
    }
    watcher->wasConfirmed = watcher->confirmed();
    if (controlChanged && onControlChanged_) {
        onControlChanged_();
    }
    return watcher;
}

void LiveHub::unregisterWatcher(const std::vector<std::string>& channels) noexcept {
    removeExpired(watchers_);
    bool controlChanged = false;
    for (const auto& channel : channels) {
        const auto slot = watchersByChannel_.find(channel);
        if (slot == watchersByChannel_.end()) {
            continue;
        }
        removeExpired(slot->second);
        if (!slot->second.empty()) {
            continue;
        }
        watchersByChannel_.erase(slot);
        if (const auto found = dynamicChannels_.find(channel); found != dynamicChannels_.end()) {
            if (found->second == WireState::Idle) {
                dynamicChannels_.erase(found);
            } else if (found->second == WireState::Subscribed) {
                // Re-registration before the writer runs retains confirmation.
                controlChanged = true;
            }
        }
    }
    if (controlChanged && onControlChanged_) {
        onControlChanged_();
    }
}

std::shared_ptr<common::LivePort::Subscription> LiveHub::subscribe(
    std::vector<std::string> channels,
    std::optional<std::string> sessionChannel,
    std::string userId,
    std::string sessionId,
    std::function<void()> wake
) {
    auto subscriber = std::make_shared<Subscriber>();
    subscriber->hub = shared_from_this();
    subscriber->channels = std::move(channels);
    subscriber->sessionChannel = std::move(sessionChannel);
    subscriber->userId = std::move(userId);
    subscriber->sessionId = std::move(sessionId);
    subscriber->wake = std::move(wake);
    for (const auto& [channel, count] : trackedChannels_) {
        if (std::ranges::find(subscriber->channels, channel) != subscriber->channels.end()) {
            subscriber->readers.push_back(count);
            ++*count;
        }
    }
    subscribers_.push_back(subscriber);
    return subscriber;
}

std::shared_ptr<const std::atomic_size_t> LiveHub::trackSubscribers(std::string channel) {
    auto& count = trackedChannels_[std::move(channel)];
    if (!count) {
        count = std::make_shared<std::atomic_size_t>(0);
    }
    return count;
}

void LiveHub::configureChannels(std::string authRevoke, const std::vector<std::string>& staticChannels) {
    authRevokeChannel_ = std::move(authRevoke);
    staticChannels_.clear();
    for (const auto& channel : staticChannels) {
        staticChannels_.insert(channel);
        dynamicChannels_.erase(channel);
    }
}

bool LiveHub::isChannelConfirmed(std::string_view channel) const noexcept {
    if (staticChannels_.contains(channel)) {
        return confirmedStatic_.contains(channel);
    }
    const auto found = dynamicChannels_.find(channel);
    return found != dynamicChannels_.end() && found->second == WireState::Subscribed;
}

void LiveHub::setAuthRevoke(std::function<void(std::string_view, std::string_view)> callback) {
    onAuthRevoke_ = std::move(callback);
}

void LiveHub::setControlNotify(std::function<void()> callback) {
    onControlChanged_ = std::move(callback);
}

std::vector<std::string> LiveHub::beginConnection() {
    ready_ = false;
    confirmedStatic_.clear();
    std::vector<std::string> active;
    active.reserve(dynamicChannels_.size());
    for (auto it = dynamicChannels_.begin(); it != dynamicChannels_.end();) {
        if (!watchersByChannel_.contains(it->first)) {
            it = dynamicChannels_.erase(it);
            continue;
        }
        // Initial handshake frames count as in-flight SUBSCRIBE commands.
        it->second = WireState::Subscribing;
        active.push_back(it->first);
        ++it;
    }
    return active;
}

// At most one pending wire command per channel, even across rapid rebinds.
void LiveHub::takePendingControl(std::vector<std::string>& toSubscribe, std::vector<std::string>& toUnsubscribe) {
    toSubscribe.clear();
    toUnsubscribe.clear();
    for (auto& [channel, state] : dynamicChannels_) {
        if (state == WireState::Idle && watchersByChannel_.contains(channel)) {
            state = WireState::Subscribing;
            toSubscribe.push_back(channel);
        } else if (state == WireState::Subscribed && !watchersByChannel_.contains(channel)) {
            state = WireState::Unsubscribing;
            toUnsubscribe.push_back(channel);
        }
    }
}

void LiveHub::onChannelConfirmed(std::string_view channel) {
    if (staticChannels_.contains(channel)) {
        confirmedStatic_.emplace(channel);
    } else {
        const auto found = dynamicChannels_.find(channel);
        if (found == dynamicChannels_.end() || found->second != WireState::Subscribing) {
            return;
        }
        found->second = WireState::Subscribed;
        if (!watchersByChannel_.contains(channel)) {
            // Last watcher left while SUBSCRIBE was in flight.
            if (onControlChanged_) {
                onControlChanged_();
            }
            return;
        }
    }
    if (ready_) {
        if (const auto found = watchersByChannel_.find(channel); found != watchersByChannel_.end()) {
            visit(found->second, watcherSnapshot_, [](ChannelWatcher& watcher) {
                watcher.confirm(false);
            });
        }
    }
}

void LiveHub::onChannelUnsubscribed(std::string_view channel) {
    const auto found = dynamicChannels_.find(channel);
    if (found == dynamicChannels_.end() || found->second != WireState::Unsubscribing) {
        return;
    }
    if (!watchersByChannel_.contains(channel)) {
        dynamicChannels_.erase(found);
        return;
    }
    // Another watcher arrived while UNSUBSCRIBE was in flight.
    found->second = WireState::Idle;
    if (onControlChanged_) {
        onControlChanged_();
    }
}

void LiveHub::onSubscriptionReady(bool recovered) {
    ready_ = true;
    visit(subscribers_, subscriberSnapshot_, [recovered](Subscriber& subscriber) {
        if (recovered) {
            subscriber.markOverflow();
        } else {
            subscriber.notify();
        }
    });
    visit(watchers_, watcherSnapshot_, [recovered](ChannelWatcher& watcher) {
        watcher.confirm(recovered);
    });
    if (recovered && onAuthRevoke_) {
        onAuthRevoke_("invalidate", {});
    }
}

void LiveHub::onSubscriptionLost() {
    ready_ = false;
    confirmedStatic_.clear();
    for (auto it = dynamicChannels_.begin(); it != dynamicChannels_.end();) {
        if (!watchersByChannel_.contains(it->first)) {
            it = dynamicChannels_.erase(it);
        } else {
            it->second = WireState::Idle;
            ++it;
        }
    }
    visit(subscribers_, subscriberSnapshot_, [](Subscriber& subscriber) {
        subscriber.markOverflow();
    });
    visit(watchers_, watcherSnapshot_, [](ChannelWatcher& watcher) {
        if (std::exchange(watcher.wasConfirmed, false) && watcher.onStateChanged) {
            watcher.onStateChanged(false);
        }
    });
}

void LiveHub::dispatch(std::string_view channel, std::string_view payload) {
    const bool revocation = !authRevokeChannel_.empty() && channel == authRevokeChannel_;
    if (revocation) {
        const auto event = message::live::decodeAuthRevoke(payload);
        if (onAuthRevoke_) {
            onAuthRevoke_(event.kind, event.targetId);
        }
        visit(subscribers_, subscriberSnapshot_, [&event](Subscriber& subscriber) {
            if (subscriber.isRevoked || !event.matches(subscriber.userId, subscriber.sessionId)) {
                return;
            }
            if (event.kind == "user") {
                // User-wide hints have no session version. Recheck committed
                // state instead of closing a connection opened after the change.
                subscriber.markOverflow();
            } else {
                subscriber.isRevoked = true;
                subscriber.untrack();
                subscriber.queue.clear();
                subscriber.notify();
            }
        });
    }
    // Debug WebSockets use watchers, not SSE subscriptions. Deliver the
    // notification after installing the accepting Worker's tombstone.
    if (const auto found = watchersByChannel_.find(channel); found != watchersByChannel_.end()) {
        visit(found->second, watcherSnapshot_, [channel, payload](ChannelWatcher& watcher) {
            if (watcher.onMessage) {
                watcher.onMessage(channel, payload);
            }
        });
    }
    if (!revocation) {
        notifySubscribers(channel, payload);
    }
}

void LiveHub::notifySubscribers(std::string_view channel, std::string_view payload) {
    visit(subscribers_, subscriberSnapshot_, [channel, payload](Subscriber& subscriber) {
        subscriber.acceptMessage(channel, payload);
    });
}

LocalChanges::LocalChanges(ruvia::worker_ref worker, const std::shared_ptr<LiveHub>& hub, const message::RedisChannelScope& scope)
    : worker_(std::move(worker)), hub_(hub) {
    namespace topic = message::live::topic;
    for (const auto name : { topic::kDeviceState, topic::kLink, topic::kRuntimeConfig }) {
        auto& channel = channels_[name];
        channel.name = message::live::channel(scope, name);
        channel.readers = hub->trackSubscribers(channel.name);
    }
}

void LocalChanges::notify(std::string_view topic, std::string_view ids) {
    const auto& channel = channels_.at(topic);
    if (!channel.readers->load(std::memory_order_relaxed)) {
        return;
    }
    {
        const std::lock_guard lock(mutex_);
        const bool idle = pending_.empty();
        pending_.add(channel.name, ids);
        if (!idle) {
            return;
        }
    }
    (void)worker_.defer_completion([self = shared_from_this()] {
        message::live::ChangeSet changes;
        {
            const std::lock_guard lock(self->mutex_);
            changes.topics.swap(self->pending_.topics);
        }
        if (const auto hub = self->hub_.lock()) {
            for (const auto& [name, affected] : changes.topics) {
                std::string payload;
                if (affected) {
                    for (const auto& id : *affected) {
                        if (!payload.empty()) {
                            payload += ',';
                        }
                        payload += id;
                    }
                }
                hub->notifySubscribers(name, payload);
            }
        }
    });
}

} // namespace service::live
