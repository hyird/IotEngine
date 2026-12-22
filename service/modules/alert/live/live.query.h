#pragma once

#include <optional>
#include <string>
#include <vector>

#include <ruvia/model_scalars.h>
#include <ruvia/task.h>

#include "service/common/live/live.message.h"
#include "service/middleware/live/live.channel.h"
#include "service/middleware/live/live.collection.h"
#include "service/middleware/request_context.h"
#include "service/modules/alert/alert.types.h"

namespace service::alert {

// The request coroutine owns this query for the entire serveLive call.
class AlertLiveQuery final {
  public:
    explicit AlertLiveQuery(const AlertListQuery& parameters);
    [[nodiscard]] std::vector<service::middleware::LiveChannel> channels() &;

  private:
    ruvia::task<std::string> snapshot(service::middleware::RequestContext& request);
    ruvia::task<std::optional<std::string>> update(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes);
    static ruvia::task<std::string> stats(service::middleware::RequestContext& request);

    const AlertListQuery& parameters_;
    service::middleware::LiveCollection records_{ true };
    std::vector<ruvia::uuid> visibleIds_;
};

} // namespace service::alert
