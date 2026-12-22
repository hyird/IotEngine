#include "service/features/open_access/event_dispatcher.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <exception>
#include <optional>
#include <stdexcept>
#include <utility>

#include <ruvia/redis_executor.h>

#include "service/common/access/access.message.h"
#include "service/common/worker/identity.h"
#include "service/features/open_access/delivery_batch.h"
#include "service/features/open_access/delivery_catalog.h"
#include "service/features/open_access/delivery_payload.h"
#include "service/features/open_access/delivery_store.h"
#include "service/features/open_access/device_event_queue.h"
#include "service/features/open_access/target_delivery.h"
#include "service/infra/redis/streams.h"

namespace service::access::delivery {

ruvia::task<void> EventDeliveryDispatcher::dispatch(ruvia::web_worker_context& context, std::string_view stream, std::string_view group, std::vector<message::StreamMessage>& messages, const BoundDevices& boundDevices, ruvia::stop_token stop) {
    DeviceEventQueue queues;
    std::vector<message::StreamMessage> completed;
    completed.reserve(messages.size());
    for (auto& event : messages) {
        if (boundDevices.contains(event.get("device_id")) && message::supportedEvent(event.get("event_type"))) {
            queues.push(event);
        } else {
            completed.push_back(std::move(event));
        }
    }
    const auto devices = queues.devices();
    const auto catalog = co_await loadCatalog(context, devices);
    const auto realtimeDevices = queues.devices(true);
    const auto realtime = co_await loadRealtimeDataBatch(context, realtimeDevices, catalog);
    std::exception_ptr firstError;
    while (!stop.stop_requested()) {
        const auto heads = queues.heads();
        if (heads.empty()) {
            break;
        }
        std::array<std::exception_ptr, DeviceEventQueue::kConcurrency> errors{};
        co_await runBatch(context.worker(), heads.size(), stop, [&](std::size_t index, ruvia::stop_token token) -> ruvia::task<void> {
            try {
                co_await deliver(context, *heads[index], catalog, realtime, token);
                if (token.stop_requested()) {
                    throw std::runtime_error("open access delivery cancelled");
                }
            } catch (...) {
                errors[index] = std::current_exception();
            }
        });
        for (std::size_t index = 0; index < heads.size(); ++index) {
            auto& event = *heads[index];
            queues.finish(event, !errors[index]);
            if (!errors[index]) {
                completed.push_back(std::move(event));
            } else if (!firstError) {
                firstError = errors[index];
            }
        }
    }
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    co_await infra::redis::acknowledgeAndDeleteMany(ruvia::redis(context), identity.channels, stream, group, completed);
    if (firstError) {
        std::rethrow_exception(firstError);
    }
}

ruvia::task<void> EventDeliveryDispatcher::deliver(ruvia::web_worker_context& context, const message::StreamMessage& message, const Catalog& catalog, const std::unordered_map<std::string, std::string>& realtime, ruvia::stop_token stop) {
    const auto device = catalog.find(message.get("device_id"));
    if (device == catalog.end()) {
        co_return;
    }
    const auto found = device->second.targets.find(message.get("event_type"));
    if (found == device->second.targets.end()) {
        co_return;
    }
    const auto delivery = buildDelivery(context, message, device->second, realtime);
    const auto targets = co_await initialTargets(context, delivery, found->second);
    for (std::size_t offset = 0; offset < targets.size() && !stop.stop_requested(); offset += kTargetConcurrency) {
        const auto count = std::min(kTargetConcurrency, targets.size() - offset);
        co_await runBatch(context.worker(), count, stop, [&](std::size_t index, ruvia::stop_token token) {
            return targets_.attempt(context, *targets[offset + index], delivery, token);
        });
    }
}

} // namespace service::access::delivery
