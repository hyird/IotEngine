#pragma once

#include <span>
#include <string_view>
#include <vector>

#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/messaging/stream.h"
#include "service/features/open_access/access.types.h"

namespace service::access::delivery {

ruvia::task<BoundDevices> loadBoundDevices(ruvia::web_worker_context& context);

// 首次投递和每批到期认领都从 PostgreSQL 读取当前授权，仅查询本批设备和目标。
ruvia::task<Catalog> loadCatalog(ruvia::web_worker_context& context, std::span<const std::string_view> deviceIds, std::span<const std::string_view> targetIds = {});

ruvia::task<BoundDevices> reloadCatalog(ruvia::web_worker_context& context, std::string_view receiptConsumer, const std::vector<message::StreamMessage>& messages);

} // namespace service::access::delivery
