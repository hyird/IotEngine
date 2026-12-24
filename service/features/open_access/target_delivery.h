#pragma once

#include <cstdint>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/features/open_access/access.types.h"
#include "service/features/open_access/delivery_store.h"
#include "service/features/open_access/mqtt.transport.h"
#include "service/features/open_access/webhook.transport.h"

namespace service::access::delivery {

class TargetDelivery final {
  public:
    TargetDelivery(OutboundTransport& transport, const message::RedisChannelScope& channels) : webhook_(transport), mqtt_(transport), results_(channels) {}

    ruvia::task<void> deliver(ruvia::web_worker_context& context, InitialDelivery& plan, ruvia::stop_token stop);

    ruvia::task<void> attempt(ruvia::web_worker_context& context, const Target& target, const Delivery& delivery, ruvia::stop_token stop, std::string_view claimToken = {}, std::int64_t previousAttempts = 0);

  private:
    WebhookClient webhook_;
    MqttPublisher mqtt_;
    DeliveryResults results_;
};

} // namespace service::access::delivery
