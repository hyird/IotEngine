#include "service/features/open_access/event_dispatcher.h"

#include <array>
#include <cstddef>
#include <exception>
#include <optional>
#include <span>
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

ruvia::task<void> EventDeliveryDispatcher::dispatch(ruvia::web_worker_context& context, std::string_view stream, std::string_view group, std::vector<message::StreamMessage>& messages, ruvia::stop_token stop) {
    DeviceEventQueue queues;
    std::vector<message::StreamMessage> completed;
    completed.reserve(messages.size());
    for (auto& event : messages) {
        if (message::supportedEvent(event.get("event_type"))) {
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
        std::array<InitialDelivery, DeviceEventQueue::kConcurrency> plans;
        auto round = std::span(plans).first(heads.size());
        for (std::size_t index = 0; index < heads.size(); ++index) {
            const auto& message = *heads[index];
            const auto device = catalog.find(message.get("device_id"));
            if (device == catalog.end()) {
                continue;
            }
            const auto found = device->second.targets.find(message.get("event_type"));
            if (found == device->second.targets.end()) {
                continue;
            }
            try {
                round[index].delivery = buildDelivery(context, message, device->second, realtime);
                round[index].candidates = found->second;
            } catch (...) {
                round[index].error = std::current_exception();
            }
        }
        try {
            co_await initialTargets(context, round);
        } catch (...) {
            // 整次查询失败也不回滚已取得完整进度的设备，或阻塞没有订阅的设备。
            for (auto& plan : round) {
                if (!plan.candidates.empty() && !plan.error) {
                    plan.error = std::current_exception();
                }
            }
        }
        if (stop.stop_requested()) {
            break;
        }
        std::array<InitialDelivery*, DeviceEventQueue::kConcurrency> active;
        std::size_t count = 0;
        for (auto& plan : round) {
            if (!plan.error && !plan.targets.empty()) {
                active[count++] = &plan;
            }
        }
        co_await runBatch(context.worker(), count, stop, [&](std::size_t index, ruvia::stop_token token) {
            return targets_.deliver(context, *active[index], token);
        });
        for (std::size_t index = 0; index < heads.size(); ++index) {
            auto& event = *heads[index];
            const auto& error = round[index].error;
            queues.finish(event, !error);
            if (!error) {
                completed.push_back(std::move(event));
            } else if (!firstError) {
                firstError = error;
            }
        }
    }
    const auto& identity = context.worker_state<std::optional<common::WorkerIdentity>>().value();
    co_await infra::redis::acknowledgeAndDeleteMany(ruvia::redis(context), identity.channels, stream, group, completed);
    if (firstError) {
        std::rethrow_exception(firstError);
    }
}

} // namespace service::access::delivery
