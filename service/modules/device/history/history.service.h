#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/context.h>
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
    static ruvia::task<service::common::Result<std::string>> list(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body);

    // 总数与页内容取自同一快照。不带管理端身份只取点值，不读取报文。
    static ruvia::task<service::common::Result<HistoryPage>> page(ruvia::db_executor database, HistoryRange range, service::common::Page pagination, const DeviceActor* reader = nullptr, std::optional<HistoryCursor> cursor = std::nullopt, ruvia::context* workerContext = nullptr);
    static ruvia::task<std::vector<message::telemetry::FrameLayout>> layouts(ruvia::db_executor database, std::span<const std::string_view> ids);

    // 仅在无精度截断的标准四位正年份 RFC 3339 时间戳上直转 TIMESTAMPTZ，激活计划期分块裁剪。
    [[nodiscard]] static std::optional<ruvia::utc_microseconds> tryParseUtcBound(std::string_view text) noexcept;
    // 将 PostgreSQL bytea[] 文本编码为大写十六进制 JSON 数组；空数组返回空值以继续回退共享或旧版原文。
    [[nodiscard]] static std::optional<std::string> encodeRawPacketsHexJson(std::string_view pgByteaArray);
};

} // namespace service::device
