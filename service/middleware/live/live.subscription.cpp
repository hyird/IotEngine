#include "service/middleware/live/live.subscription.h"

#include <algorithm>
#include <cstddef>

#include <ruvia/wait_result.h>

#include "service/common/http/http.h"
#include "service/common/worker/identity.h"
#include "service/middleware/auth.h"

namespace service::middleware {

namespace topic = service::message::live::topic;

bool LiveChannel::interested(std::string_view name, std::string_view payload) const {
    if ((paused && name != accessTopic) || std::ranges::find(topics, name) == topics.end()) {
        return false;
    }
    if (!acceptsId || payload.empty()) {
        return true;
    }
    for (;;) {
        const auto separator = payload.find(',');
        if (acceptsId(name, payload.substr(0, separator))) {
            return true;
        }
        if (separator == std::string_view::npos) {
            return false;
        }
        payload.remove_prefix(separator + 1);
    }
}

LiveSubscription::LiveSubscription(
    ruvia::context& context,
    std::vector<std::string> topics,
    const std::vector<LiveChannel>& active,
    ruvia::stop_token cancellation
) : hub_(context.worker_state<std::shared_ptr<service::common::LivePort>>()),
    topics_(std::move(topics)),
    combinedStop_({ std::move(cancellation), revokedStop_.token() }),
    stopToken_(combinedStop_.token()),
    wake_(context.worker()) {
    if (!hub_) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "实时订阅服务未装配", 503);
    }
    std::sort(topics_.begin(), topics_.end());
    topics_.erase(std::unique(topics_.begin(), topics_.end()), topics_.end());
    const auto& scope = context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
    channels_.reserve(topics_.size());
    for (const auto& topic : topics_) {
        channels_.push_back(service::message::live::channel(scope, topic));
    }
    const auto* auth = context.state().try_get<AuthenticatedUser>();
    subscriber_ = hub_->subscribe(
        channels_,
        auth ? auth->userId : std::string{},
        auth ? auth->sessionId : std::string{},
        [this] {
            wake_.notify();
        },
        // The vector belongs to the stream and is replaced in place before
        // each new scope's first read. Recovery always bypasses this filter.
        [this, &active](std::size_t index, std::string_view payload) {
            const auto& name = topics_[index];
            return name == topic::kAuth || std::ranges::any_of(active, [&](const LiveChannel& channel) {
                       return channel.interested(name, payload);
                   });
        }
    );
    syncFromHub();
}

bool LiveSubscription::ready() {
    syncFromHub();
    return ready_;
}

const ruvia::stop_token& LiveSubscription::stop_token() const {
    return stopToken_;
}

std::uint64_t LiveSubscription::generation() const {
    return authorization.generation();
}

ruvia::task<LiveWait> LiveSubscription::wait(std::optional<ruvia::operation_timeout> timeout) {
    syncFromHub();
    if (stopToken_.stop_requested()) {
        co_return LiveWait::Stopped;
    }
    if (ready_ && (!pending_.empty() || scopePending())) {
        co_return LiveWait::Changed;
    }
    const auto status = co_await wake_.wait({ .timeout_ = timeout, .stop_token_ = stopToken_ });
    syncFromHub();
    if (stopToken_.stop_requested()) {
        co_return LiveWait::Stopped;
    }
    if (status == ruvia::wait_status::value) {
        co_return LiveWait::Changed;
    }
    co_return status == ruvia::wait_status::timed_out ? LiveWait::TimedOut : LiveWait::Stopped;
}

service::message::live::ChangeSet LiveSubscription::take() {
    syncFromHub();
    return std::exchange(pending_, {});
}

bool LiveSubscription::replaceScope(std::string scope) {
    if (stopToken_.stop_requested() || subscriber_->revoked()) {
        return false;
    }
    pendingScope_ = std::move(scope);
    wake_.notify();
    return true;
}

void LiveSubscription::syncFromHub() {
    if (!subscriber_) {
        return;
    }
    if (subscriber_->revoked()) {
        ready_ = false;
        authorization.invalidate();
        revokedStop_.request_stop();
        return;
    }
    if (!hub_->ready()) {
        if (std::exchange(ready_, false)) {
            pending_ = {};
            authorization.invalidate();
        }
        return;
    }
    // Discard facts loaded during the unpositioned interval as well as those
    // cached before the connection went down.
    if (!ready_) {
        authorization.invalidate();
        ready_ = true;
        pending_.recovered = std::exchange(connectedOnce_, true);
    }
    if (subscriber_->consumeOverflow()) {
        authorization.invalidate();
        pending_.recovered = true;
    }
    for (const auto& [channel, payload] : subscriber_->drain()) {
        accept(channel, payload);
    }
}

void LiveSubscription::accept(std::string_view channel, std::string_view payload) {
    const auto found = std::find(channels_.begin(), channels_.end(), channel);
    const auto index = static_cast<std::size_t>(found - channels_.begin());
    const auto& topic = topics_[index];
    if (topic == service::message::live::topic::kAuth || topic == service::message::live::topic::kAccess || topic == service::message::live::topic::kDeviceAccess) {
        authorization.invalidate();
    }
    pending_.add(topic, payload);
}

} // namespace service::middleware
