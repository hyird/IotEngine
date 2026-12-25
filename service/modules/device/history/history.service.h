#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/telemetry/frame.message.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.types.h"
#include "service/modules/device/history/history.types.h"

namespace service::device {

struct DeviceActor;

class DeviceHistoryService final {
  public:
    static ruvia::task<service::common::Result<HistoryPageDto>> list(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body);

    // limit 非空时最多数到该值。
    static ruvia::task<std::int64_t> count(ruvia::db_executor database, HistoryRange range, std::optional<std::int64_t> limit = std::nullopt);
    // 不带管理端身份的读取只取点值，不读取报文。
    static ruvia::task<std::vector<HistoryRecord>> records(ruvia::db_executor database, HistoryRange range, HistoryWindow window, const DeviceActor* reader = nullptr);
    static ruvia::task<std::vector<message::telemetry::FrameLayout>> layouts(ruvia::db_executor database, std::span<const std::string_view> ids);
};

} // namespace service::device
