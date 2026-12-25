#pragma once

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
#include "service/infra/worker/wake.h"
#include "service/middleware/live/live.channel.h"
#include "service/middleware/request_context.h"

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
        std::shared_ptr<service::common::LivePort> hub,
        std::vector<std::string> topics,
        const std::vector<LiveChannel>& active,
        ruvia::stop_token cancellation
    );

    [[nodiscard]] bool ready();
    [[nodiscard]] const ruvia::stop_token& stop_token() const;
    [[nodiscard]] std::uint64_t generation() const;
    ruvia::task<LiveWait> wait(std::optional<ruvia::operation_timeout> timeout = std::nullopt);
    [[nodiscard]] service::message::live::ChangeSet take();

    // Scope replacements are complete, not deltas. Keep only the latest one,
    // independently of the Pub/Sub queue, including during recovery.
    [[nodiscard]] bool replaceScope(std::string scope);

    [[nodiscard]] bool scopePending() const noexcept { return pendingScope_.has_value(); }

    [[nodiscard]] std::optional<std::string> takeScope() { return std::exchange(pendingScope_, std::nullopt); }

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
    service::infra::WakeLatch wake_;
    service::message::live::ChangeSet pending_;
    std::optional<std::string> pendingScope_;
    bool ready_ = false;
    bool connectedOnce_ = false;
    // Unregister the callback before destroying the wake latch it borrows.
    std::shared_ptr<service::common::LivePort::Subscription> subscriber_;
};

} // namespace service::middleware
