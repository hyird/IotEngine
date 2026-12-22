#include "service/middleware/live/live.subscription.h"

#include <algorithm>
#include <cstddef>

#include <ruvia/wait_result.h>

#include "service/common/http/http.h"
#include "service/common/worker/identity.h"
#include "service/middleware/auth.h"

namespace service::middleware {

LiveSubscription::LiveSubscription(
    ruvia::context& context,
    std::vector<std::string> topics,
    ruvia::stop_token cancellation,
    std::optional<std::string> sessionChannel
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
    channels_.reserve(topics_.size() + (sessionChannel ? 1 : 0));
    for (const auto& topic : topics_) {
        channels_.push_back(service::message::live::channel(scope, topic));
    }
    if (sessionChannel) {
        channels_.push_back(*sessionChannel);
    }
    const auto* auth = context.state().try_get<AuthenticatedUser>();
    subscriber_ = hub_->subscribe(
        channels_,
        std::move(sessionChannel),
        auth ? auth->userId : std::string{},
        auth ? auth->sessionId : std::string{},
        [this] {
            wake_.notify();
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

ruvia::task<LiveWait> LiveSubscription::wait(ruvia::operation_timeout timeout) {
    syncFromHub();
    if (subscriber_ && subscriber_->revoked()) {
        co_return LiveWait::Stopped;
    }
    if (ready_ && (!pending_.empty() || scopeChanged_)) {
        co_return LiveWait::Changed;
    }
    const auto status = co_await wake_.wait({ .timeout_ = timeout, .stop_token_ = stopToken_ });
    syncFromHub();
    if (subscriber_ && subscriber_->revoked()) {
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

bool LiveSubscription::takeScopeChanged() {
    syncFromHub();
    return std::exchange(scopeChanged_, false);
}

void LiveSubscription::syncFromHub() {
    if (!subscriber_) {
        return;
    }
    if (subscriber_->revoked()) {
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
    if (subscriber_->consumeScopeChanged()) {
        scopeChanged_ = true;
    }
    for (const auto& [channel, payload] : subscriber_->drain()) {
        accept(channel, payload);
    }
}

void LiveSubscription::accept(std::string_view channel, std::string_view payload) {
    const auto found = std::find(channels_.begin(), channels_.end(), channel);
    const auto index = static_cast<std::size_t>(found - channels_.begin());
    if (index >= topics_.size()) {
        return; // Session scope notifications are not business topics.
    }
    const auto& topic = topics_[index];
    if (topic == service::message::live::topic::kAuth || topic == service::message::live::topic::kAccess) {
        authorization.invalidate();
    }
    pending_.add(topic, payload);
}

} // namespace service::middleware
