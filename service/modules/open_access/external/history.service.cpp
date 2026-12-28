#include "service/modules/open_access/external/history.service.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <iterator>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>
#include <ruvia/http_date.h>
#include <ruvia/json_codec.h>
#include <ruvia/model_json.h>

#include "service/common/access/realtime.types.h"
#include "service/common/http/http.h"
#include "service/common/types/timestamp.h"
#include "service/entities/device.entity.h"
#include "service/modules/device/history/history.service.h"
#include "service/modules/open_access/external/query.service.h"
#include "service/modules/open_access/open_access.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/utils/text.h"

namespace service::open_access {
namespace {

namespace wire = service::message::access;
using Device = service::entities::DeviceEntity;

struct CompiledOpenPoint final {
    std::uint32_t ordinal{};
    std::string beforeValue;
    std::string afterValueBeforeTime;
};

using CompiledOpenPoints = std::vector<CompiledOpenPoint>;

ruvia::task<std::optional<entities::DeviceSummary>> findDevice(ruvia::db_executor database, std::string_view id) {
    auto query = database.repository<Device>().query_builder("d");
    query.select({ Device::column<"name">("d").select(), { "code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("d").to_expr(), "device_code"), ruvia::db_expr::value("") }) } })
        .where(Device::column<"id">("d") == id)
        .and_where(Device::column<"deleted_at">("d").is_null());
    co_return co_await query.get_first<entities::DeviceSummary>();
}

// 不含媒体点位，按点位 ID 排序，预编译固定 JSON 前缀与单位片段。
CompiledOpenPoints compileOpenPoints(const message::telemetry::FrameLayout& layout) {
    const auto& points = layout.points;
    std::vector<std::uint32_t> ordinals;
    ordinals.reserve(points.size());
    for (std::uint32_t ordinal = 0; ordinal < points.size(); ++ordinal) {
        if (!points[ordinal].get<"type">()) {
            ordinals.push_back(ordinal);
        }
    }
    std::ranges::sort(ordinals, {}, [&points](std::uint32_t ordinal) {
        return points[ordinal].get<"id">().view();
    });

    CompiledOpenPoints compiled;
    compiled.reserve(ordinals.size());
    for (std::size_t idx = 0; idx < ordinals.size(); ++idx) {
        const auto ordinal = ordinals[idx];
        const auto& attributes = points[ordinal];
        const auto id = attributes.get<"id">().view();
        const auto name = attributes.get<"name">().view();
        CompiledOpenPoint entry;
        entry.ordinal = ordinal;
        if (idx > 0) {
            entry.beforeValue.push_back(',');
        }
        entry.beforeValue.append("{\"id\":");
        ruvia::append_json_string(entry.beforeValue, id);
        entry.beforeValue.append(",\"name\":");
        ruvia::append_json_string(entry.beforeValue, name.empty() ? id : name);
        entry.beforeValue.append(",\"value\":");

        entry.afterValueBeforeTime.append(",\"unit\":");
        ruvia::append_json_string(entry.afterValueBeforeTime, attributes.get<"unit">().view());
        entry.afterValueBeforeTime.append(",\"time\":\"");
        compiled.push_back(std::move(entry));
    }
    return compiled;
}

void appendRecordJson(
    std::string& out,
    std::string_view itemPrefix,
    const message::telemetry::Frame& frame,
    const CompiledOpenPoints& points
) {
    out.append(itemPrefix);
    std::array<char, ruvia::rfc3339_utc_max_size> timeBuffer{};
    const std::chrono::sys_time<std::chrono::milliseconds> atMs{ std::chrono::milliseconds{ frame.at } };
    const auto formattedTime = ruvia::format_rfc3339_utc_to(atMs, timeBuffer).value_or(std::string_view{});
    for (const auto& point : points) {
        out.append(point.beforeValue);
        out.append(message::telemetry::historicalValue(frame.value(point.ordinal)));
        out.append(point.afterValueBeforeTime);
        out.append(formattedTime);
        out.append("\"}");
    }
    out.append("]}");
}

} // namespace

ruvia::task<service::common::Result<ruvia::json_value>> ExternalHistoryService::history(
    service::middleware::RequestContext& c,
    const AccessSession& session,
    std::string_view deviceId
) {
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, deviceId, "设备 ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    if (!session.allowsDevice(deviceId)) {
        co_return service::common::err(kForbiddenErrorCode, "AccessKey 无权访问该设备", 403);
    }
    const auto database = db(c);
    // 设备不存在优先于参数错误。
    const auto device = co_await findDevice(database, deviceId);
    if (!device) {
        co_return service::common::err(kNotFoundErrorCode, "设备不存在", 404);
    }
    const auto& request = c.connection().request();
    const auto startParam = ExternalQueryService::parameter(request, "startTime");
    if (!startParam) {
        co_return service::common::err(startParam.error());
    }
    const auto endParam = ExternalQueryService::parameter(request, "endTime");
    if (!endParam) {
        co_return service::common::err(endParam.error());
    }
    const auto start = service::utils::trim(*startParam);
    const auto end = service::utils::trim(*endParam);
    if (start.empty() || end.empty()) {
        co_return service::common::err(kInvalidRequestErrorCode, "startTime 和 endTime 不能为空", 400);
    }
    if (!service::common::parseUtcTimestamp(start) || !service::common::parseUtcTimestamp(end)) {
        co_return service::common::err(kInvalidRequestErrorCode, "时间范围格式错误", 400);
    }
    const auto pagination = service::common::tryPage(request);
    if (!pagination) {
        co_return service::common::err(pagination.error());
    }
    using service::device::DeviceHistoryService;
    const service::device::HistoryRange range{ deviceId, start, end };
    const auto data = co_await DeviceHistoryService::page(database, range, *pagination, nullptr, std::nullopt, &c.connection());
    if (!data) {
        co_return service::common::err(data.error());
    }

    std::string itemPrefix = "{\"device\":";
    itemPrefix.append(ruvia::to_json(wire::deviceReference(deviceId, device->get<"code">(), device->get<"name">())));
    itemPrefix.append(",\"points\":[");

    std::string json;
    json.reserve(96 + data->records.size() * (itemPrefix.size() + 256));
    json.append("{\"list\":[");

    std::vector<std::pair<const message::telemetry::FrameLayout*, CompiledOpenPoints>> cachedLayouts;
    for (std::size_t idx = 0; idx < data->records.size(); ++idx) {
        if (idx > 0) {
            json.push_back(',');
        }
        const auto& record = data->records[idx];
        const auto* layoutPtr = record.frame->layout.get();
        auto found = std::ranges::find(cachedLayouts, layoutPtr, &std::pair<const message::telemetry::FrameLayout*, CompiledOpenPoints>::first);
        if (found == cachedLayouts.end()) {
            cachedLayouts.emplace_back(layoutPtr, compileOpenPoints(*layoutPtr));
            found = std::prev(cachedLayouts.end());
        }
        appendRecordJson(json, itemPrefix, *record.frame, found->second);
    }

    const auto total = data->total;
    const auto totalPages = (total + pagination->pageSize - 1) / pagination->pageSize;
    json.append("],\"total\":");
    ruvia::append_decimal(json, total);
    json.append(",\"page\":");
    ruvia::append_decimal(json, pagination->page);
    json.append(",\"pageSize\":");
    ruvia::append_decimal(json, pagination->pageSize);
    json.append(",\"totalPages\":");
    ruvia::append_decimal(json, totalPages);
    json.push_back('}');
    co_return ruvia::json_value::parse(std::move(json)).value();
}

} // namespace service::open_access
