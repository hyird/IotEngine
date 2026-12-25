#pragma once

#include <chrono>
#include <optional>
#include <string>
#include <vector>

#include <ruvia/model_scalars.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/middleware/live/live.channel.h"
#include "service/middleware/live/live.collection.h"
#include "service/middleware/request_context.h"
#include "service/modules/alert/alert.types.h"

namespace service::alert {

// The SQL lower bound and its expiry must describe the same UTC day.
struct AlertStatsWindow final {
    std::chrono::sys_days day;
    std::chrono::steady_clock::time_point expires;

    constexpr AlertStatsWindow(std::chrono::system_clock::time_point now, std::chrono::steady_clock::time_point local)
        : day(std::chrono::floor<std::chrono::days>(now)),
          expires(local + std::chrono::ceil<std::chrono::steady_clock::duration>(day + std::chrono::days{ 1 } - now)) {}
};

// The request coroutine owns this query for the entire serveLive call.
class AlertLiveQuery final {
  public:
    explicit AlertLiveQuery(const AlertListQuery& parameters);
    [[nodiscard]] std::vector<service::middleware::LiveChannel> channels() &;

  private:
    ruvia::task<service::common::Result<std::string>> snapshot(service::middleware::RequestContext& request);
    ruvia::task<service::common::Result<std::optional<std::string>>> update(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes);
    ruvia::task<service::common::Result<std::string>> stats(service::middleware::RequestContext& request);

    const AlertListQuery& parameters_;
    service::middleware::LiveCollection records_{ true };
    std::vector<ruvia::uuid> visibleIds_;
    std::chrono::steady_clock::time_point nextDay_{};
};

} // namespace service::alert
