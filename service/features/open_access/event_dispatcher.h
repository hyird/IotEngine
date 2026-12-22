#pragma once

#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/stream.h"
#include "service/features/open_access/access.types.h"

namespace service::access::delivery {

class TargetDelivery;

class EventDeliveryDispatcher final {
  public:
    explicit EventDeliveryDispatcher(TargetDelivery& targets) : targets_(targets) {}

    ruvia::task<void> dispatch(ruvia::web_worker_context& context, std::string_view stream, std::string_view group, std::vector<message::StreamMessage>& messages, const BoundDevices& boundDevices, ruvia::stop_token stop);

  private:
    ruvia::task<void> deliver(ruvia::web_worker_context& context, const message::StreamMessage& message, const Catalog& catalog, const std::unordered_map<std::string, std::string>& realtime, ruvia::stop_token stop);
    TargetDelivery& targets_;
};

} // namespace service::access::delivery
