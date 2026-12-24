#include "service/features/open_access/target_delivery.h"

#include <algorithm>
#include <exception>
#include <span>
#include <stdexcept>

#include "service/common/messaging/envelope.h"
#include "service/features/open_access/delivery_batch.h"

namespace service::access::delivery {

ruvia::task<void> TargetDelivery::deliver(ruvia::web_worker_context& context, InitialDelivery& plan, ruvia::stop_token stop) {
    auto remaining = std::span(plan.targets);
    try {
        while (!remaining.empty() && !stop.stop_requested()) {
            const auto batch = remaining.first(std::min(kTargetConcurrency, remaining.size()));
            co_await runBatch(context.worker(), batch.size(), stop, [&](std::size_t index, ruvia::stop_token token) {
                return attempt(context, *batch[index], plan.delivery, token);
            });
            remaining = remaining.subspan(batch.size());
        }
        if (stop.stop_requested()) {
            throw std::runtime_error("open access delivery cancelled");
        }
    } catch (...) {
        plan.error = std::current_exception();
    }
}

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
    // 完成即登记，不能等同轮慢目标超时才写进度或开始退避。日志与该目标的后继状态原子提交。
    co_await results_.enqueue(context, target, delivery, response, claimToken, previousAttempts);
}

} // namespace service::access::delivery
