#pragma once

#include <span>
#include <string>
#include <string_view>
#include <unordered_map>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/stream.h"
#include "service/features/open_access/access.types.h"

namespace service::access::delivery {

std::string webhookEnvelope(std::string_view eventType, std::string_view occurredAt, std::string_view deliveryId, std::string_view dataJson);

std::string mergeEventData(std::string_view deviceJson, std::string_view rawData);

std::string imageEventData(std::string_view deviceJson, std::string_view rawData, std::string_view occurredAt);

ruvia::task<std::unordered_map<std::string, std::string>> loadRealtimeDataBatch(
    ruvia::web_worker_context& context,
    std::span<const std::string_view> deviceIds,
    const Catalog& catalog
);

Delivery buildDelivery(
    ruvia::web_worker_context& context,
    const message::StreamMessage& message,
    const DeviceCatalog& catalog,
    const std::unordered_map<std::string, std::string>& realtime
);

} // namespace service::access::delivery
