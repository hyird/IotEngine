#include "service/features/open_access/target_delivery.h"

#include <stdexcept>

#include "service/common/messaging/envelope.h"
#include "service/features/open_access/delivery_store.h"

namespace service::access::delivery {

ruvia::task<void> TargetDelivery::attempt(ruvia::web_worker_context& context, const Target& target, const Delivery& delivery, ruvia::stop_token stop, std::string_view claimToken, std::int64_t previousAttempts) {
    if (stop.stop_requested()) {
        throw std::runtime_error("open access delivery cancelled");
    }
    if (target.expiresAtMs != 0 && target.expiresAtMs <= message::utcNowMilliseconds()) {
        co_return;
    }
    DeliveryResponse response;
    if (target.mqtt) {
        response = co_await mqtt_.publish(target, delivery, stop);
    } else {
        response = co_await webhook_.post(target, delivery, stop);
    }
    if (stop.stop_requested()) {
        throw std::runtime_error("open access delivery cancelled");
    }
    co_await enqueueResult(context, target, delivery, response, claimToken, previousAttempts);
}

} // namespace service::access::delivery
