#pragma once

#include <string_view>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/stream.h"

namespace service::access::delivery {

class TargetDelivery;

class EventDeliveryDispatcher final {
  public:
    explicit EventDeliveryDispatcher(TargetDelivery& targets) : targets_(targets) {}

    ruvia::task<void> dispatch(ruvia::web_worker_context& context, std::string_view stream, std::string_view group, std::vector<message::StreamMessage>& messages, ruvia::stop_token stop);

  private:
    TargetDelivery& targets_;
};

} // namespace service::access::delivery
