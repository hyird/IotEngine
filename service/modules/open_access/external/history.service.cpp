#include "service/modules/open_access/external/history.service.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>

#include "service/common/access/realtime.types.h"
#include "service/common/http/http.h"
#include "service/common/types/timestamp.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device/history/history.service.h"
#include "service/modules/open_access/external/query.service.h"
#include "service/modules/open_access/open_access.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/utils/text.h"

namespace service::open_access {
namespace {

namespace wire = service::message::access;
using Device = service::device::entities::DeviceEntity;

RUVIA_MODEL(HistoryPage, RUVIA_REQUIRED_FIELD(list, ruvia::model_array<wire::RealtimeData>), RUVIA_REQUIRED_FIELD(total, std::int64_t), RUVIA_REQUIRED_FIELD(page, std::int64_t), RUVIA_REQUIRED_FIELD(pageSize, std::int64_t), RUVIA_REQUIRED_FIELD(totalPages, std::int64_t));

ruvia::task<std::optional<entities::DeviceSummary>> findDevice(ruvia::db_executor database, std::string_view id) {
    auto query = database.repository<Device>().query_builder("d");
    query.select({ Device::column<"name">("d").select(), { "code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("d").to_expr(), "device_code"), ruvia::db_expr::value("") }) } })
        .where(Device::column<"id">("d") == id)
        .and_where(Device::column<"deleted_at">("d").is_null());
    co_return co_await query.get_first<entities::DeviceSummary>();
}

// 不含媒体点位，按点位 ID 排序。
void append(ruvia::model_array<wire::RealtimePoint>& points, const message::telemetry::Frame& frame) {
    const auto& layout = frame.layout->points;
    std::vector<std::uint32_t> ordinals;
    ordinals.reserve(layout.size());
    for (std::uint32_t ordinal = 0; ordinal < layout.size(); ++ordinal) {
        if (!layout[ordinal].get<"type">()) {
            ordinals.push_back(ordinal);
        }
    }
    std::ranges::sort(ordinals, {}, [&layout](std::uint32_t ordinal) {
        return layout[ordinal].get<"id">().view();
    });
    const auto time = service::common::utcTimestampFromMilliseconds(frame.at);
    points.reserve(ordinals.size());
    for (const auto ordinal : ordinals) {
        const auto& attributes = layout[ordinal];
        const auto id = attributes.get<"id">().view();
        const auto name = attributes.get<"name">().view();
        const auto value = message::telemetry::historicalValue(frame.value(ordinal));
        auto& point = points.emplace_back();
        point.set<"id">(id).set<"name">(name.empty() ? id : name).set<"unit">(attributes.get<"unit">().view()).set<"time">(time);
        if (value == "null") {
            point.set_null<"value">();
        } else {
            point.set<"value">(ruvia::json_value::parse(value).value());
        }
    }
}

} // namespace

ruvia::task<ruvia::json_value> ExternalHistoryService::history(ruvia::context& c, const AccessSession& session, std::string_view deviceId) {
    service::common::requireUuid(kInvalidRequestErrorCode, deviceId, "设备 ID 无效");
    if (!session.allowsDevice(deviceId)) {
        service::common::fail(kForbiddenErrorCode, "AccessKey 无权访问该设备", 403);
    }
    const auto database = ruvia::db(c);
    // 设备不存在优先于参数错误。
    const auto device = co_await findDevice(database, deviceId);
    if (!device) {
        service::common::fail(kNotFoundErrorCode, "设备不存在", 404);
    }
    const auto start = service::utils::trim(ExternalQueryService::parameter(c.request(), "startTime"));
    const auto end = service::utils::trim(ExternalQueryService::parameter(c.request(), "endTime"));
    if (start.empty() || end.empty()) {
        service::common::fail(kInvalidRequestErrorCode, "startTime 和 endTime 不能为空", 400);
    }
    if (!service::common::parseUtcTimestamp(start) || !service::common::parseUtcTimestamp(end)) {
        service::common::fail(kInvalidRequestErrorCode, "时间范围格式错误", 400);
    }
    const auto pagination = service::common::page(c.request());
    using service::device::DeviceHistoryService;
    const service::device::HistoryRange range{ deviceId, start, end };
    const auto total = co_await DeviceHistoryService::count(database, range);
    HistoryPage page;
    auto& list = page.ensure<"list">();
    const service::device::HistoryWindow window{ .limit = pagination.pageSize, .offset = pagination.offset, .after = {} };
    for (const auto& record : co_await DeviceHistoryService::records(database, range, window)) {
        auto& item = list.emplace_back();
        item.set<"device">(wire::deviceReference(deviceId, device->get<"code">(), device->get<"name">()));
        append(item.ensure<"points">(), *record.frame);
    }
    page.set<"total">(total).set<"page">(pagination.page).set<"pageSize">(pagination.pageSize).set<"totalPages">((total + pagination.pageSize - 1) / pagination.pageSize);
    co_return ruvia::json_value(page);
}

} // namespace service::open_access
