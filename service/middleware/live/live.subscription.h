#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/context.h>
#include <ruvia/operation_options.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/common/live/live.message.h"
#include "service/common/live/live.port.h"
#include "service/middleware/request_context.h"
#include "service/utils/worker_task.h"

namespace service::middleware {

enum class LiveWait {
    Changed,
    TimedOut,
    Stopped,
};

// Request-owned listener on the accepting Worker's single Pub/Sub multiplexer.
class LiveSubscription final {
  public:
    LiveSubscription(
        ruvia::context& context,
        std::vector<std::string> topics,
        ruvia::stop_token cancellation,
        std::optional<std::string> sessionChannel = std::nullopt
    );

    [[nodiscard]] bool ready();
    [[nodiscard]] const ruvia::stop_token& stop_token() const;
    [[nodiscard]] std::uint64_t generation() const;
    ruvia::task<LiveWait> wait(ruvia::operation_timeout timeout);
    [[nodiscard]] service::message::live::ChangeSet take();
    [[nodiscard]] bool takeScopeChanged();

    AuthorizationCache authorization;

  private:
    void syncFromHub();
    void accept(std::string_view channel, std::string_view payload);

    std::shared_ptr<service::common::LivePort> hub_;
    std::vector<std::string> topics_;
    std::vector<std::string> channels_;
    ruvia::stop_source revokedStop_;
    ruvia::stop_group combinedStop_;
    ruvia::stop_token stopToken_;
    service::utils::WorkerWake wake_;
    service::message::live::ChangeSet pending_;
    bool scopeChanged_ = false;
    bool ready_ = false;
    bool connectedOnce_ = false;
    // Unregister the callback before destroying the wake latch it borrows.
    std::shared_ptr<service::common::LivePort::Subscription> subscriber_;
};

template <typename Serve>
ruvia::task<void> withLiveSubscription(ruvia::context& context, std::vector<std::string> topics, ruvia::stop_token cancellation, Serve serve, std::optional<std::string> sessionChannel = std::nullopt) {
    LiveSubscription subscription(context, std::move(topics), std::move(cancellation), std::move(sessionChannel));
    while (!subscription.ready() && !subscription.stop_token().stop_requested()) {
        if (co_await subscription.wait(std::chrono::seconds(15)) == LiveWait::Stopped) {
            co_return;
        }
    }
    if (!subscription.stop_token().stop_requested()) {
        co_await serve(subscription);
    }
}

} // namespace service::middleware
