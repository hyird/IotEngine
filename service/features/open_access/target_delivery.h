#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/open_access/access.types.h"
#include "service/features/open_access/mqtt.transport.h"
#include "service/features/open_access/webhook.transport.h"

namespace service::access::delivery {

class TargetDelivery final {
  public:
    explicit TargetDelivery(OutboundTransport& transport) : webhook_(transport), mqtt_(transport) {}

    ruvia::task<void> attempt(ruvia::web_worker_context& context, const Target& target, const Delivery& delivery, ruvia::stop_token stop, std::string_view claimToken = {}, std::int64_t previousAttempts = 0);

  private:
    WebhookClient webhook_;
    MqttPublisher mqtt_;
};

} // namespace service::access::delivery
