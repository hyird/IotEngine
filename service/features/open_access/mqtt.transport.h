#pragma once

#include <string>
#include <string_view>

#include <ruvia/stop_token.h>
#include <ruvia/task.h>

#include "service/features/open_access/access.types.h"

namespace service::access {

struct OutboundTransport;

class MqttPublisher final {
  public:
    explicit MqttPublisher(OutboundTransport& transport) : transport_(transport) {}

    [[nodiscard]] static std::string topic(std::string_view deviceId);
    [[nodiscard]] ruvia::task<DeliveryResponse> publish(const delivery::Target& target, const delivery::Delivery& delivery, ruvia::stop_token stop);

  private:
    OutboundTransport& transport_;
};

} // namespace service::access
