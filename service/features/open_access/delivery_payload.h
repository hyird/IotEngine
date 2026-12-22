#pragma once

#include <span>
#include <string>
#include <string_view>
#include <unordered_map>

#include <ruvia/json_value.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/stream.h"
#include "service/features/open_access/access.types.h"

namespace service::access::delivery {

using RealtimeBatch = std::unordered_map<std::string, ruvia::json_value>;

std::string webhookEnvelope(const Delivery& delivery, const DeviceCatalog& device, std::string_view rawData, const RealtimeBatch& realtime);

ruvia::task<RealtimeBatch> loadRealtimeDataBatch(
    ruvia::web_worker_context& context,
    std::span<const std::string_view> deviceIds,
    const Catalog& catalog
);

Delivery buildDelivery(
    ruvia::web_worker_context& context,
    const message::StreamMessage& message,
    const DeviceCatalog& catalog,
    const RealtimeBatch& realtime
);

} // namespace service::access::delivery
