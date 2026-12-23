#include "service/modules/device/history/history.service.h"

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_entity_codec.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_result.h>
#include <ruvia/http_date.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device_access/device_access.service.h"

namespace service::device {

namespace sql = service::common::database;

void validateHistoryQuery(const DeviceHistoryQuery& query, ruvia::model_issue_sink& issues) {
    const auto& page = query.get<"page">();
    const auto& size = query.get<"pageSize">();
    if (static_cast<bool>(page) != static_cast<bool>(size)) {
        issues.add("page", "required", "page 与 pageSize 须同时传入；同时省略时按时间范围返回全部记录");
    }
    const auto& time = query.get<"cursorReportTime">();
    const auto& id = query.get<"cursorId">();
    if (!time && !id) {
        return;
    }
    if (!time || !id || !page || !size || *page < 2) {
        issues.add("cursorReportTime", "invalid_format", "续页须同时传入 cursorReportTime、cursorId、page 和 pageSize，且 page 至少为 2");
        return;
    }
    // 只接受响应的 UTC 整秒或六位小数，避免时间解析器截断多余的小数位。
    const auto value = time->view();
    if ((value.size() != 20 && value.size() != 27) || value[10] != 'T' || !value.ends_with('Z') ||
        value.starts_with("0000") || !ruvia::parse_rfc3339_utc(value)) {
        issues.add("cursorReportTime", "invalid_format", "cursorReportTime 须原样传入上页末行的 UTC 时间");
    }
}

ruvia::db_expr DeviceHistoryService::columnarPointJson(std::string_view alias) {
    using Data = entities::DeviceDataEntity;
    const auto col = [alias]<ruvia::fixed_string Name>() {
        return ruvia::db_expr::table_column(alias, Data::column_name<Name>());
    };
    const auto valueType = col.template operator()<"value_type">();
    const auto boolValue = ruvia::db_expr::case_when(
        { { col.template operator()<"value_bool">() == sql::boolean(true), ruvia::db_expr::call("to_jsonb", { sql::integer(1) }) },
          { col.template operator()<"value_bool">() == sql::boolean(false), ruvia::db_expr::call("to_jsonb", { sql::integer(0) }) } },
        (ruvia::db_expr::value("null")).cast(ruvia::db_data_type::jsonb)
    );
    const auto numberValue = ruvia::db_expr::case_when(
        { { col.template operator()<"value_int">().is_not_null(), ruvia::db_expr::call("to_jsonb", { col.template operator()<"value_int">() }) },
          { col.template operator()<"value_text">().is_not_null(), (col.template operator()<"value_text">()).cast(ruvia::db_data_type::jsonb) } },
        ruvia::db_expr::call("to_jsonb", { col.template operator()<"value_double">() })
    );
    const auto jsonValue = ruvia::db_expr::coalesce(
        { (col.template operator()<"value_text">()).cast(ruvia::db_data_type::jsonb),
          (ruvia::db_expr::value("null")).cast(ruvia::db_data_type::jsonb) }
    );
    return ruvia::db_expr::case_when(
        { { valueType == sql::text("boolean"), boolValue },
          { valueType == sql::text("number"), numberValue },
          { valueType == sql::text("null"), (ruvia::db_expr::value("null")).cast(ruvia::db_data_type::jsonb) },
          { valueType == sql::text("json"), jsonValue } },
        ruvia::db_expr::call("to_jsonb", { col.template operator()<"value_text">() })
    );
}

// 分页：按上报时间倒序取一页，total 为范围内全部记录数。
// 不分页：按上报时间升序取范围内全部记录；total 至多数到 kHistoryRangeRecordLimit + 1，
// 超过上限时不聚合任何记录，由调用方按 total 拒绝。计数与记录在同一语句快照内取得。
ruvia::db_query DeviceHistoryService::query(std::string_view deviceId, std::string_view start, std::string_view end, std::optional<Page> requested) {
    const auto page = requested ? std::optional{ service::common::normalizePage(requested->page, requested->pageSize) } : std::nullopt;
    constexpr std::string_view kNormalizedValuesColumn = "normalized_values";
    using Acquisition = entities::DeviceDataAcquisitionEntity;
    using Data = entities::DeviceDataEntity;
    const auto reportTime = Acquisition::column<"report_time">("record").to_expr();
    const auto timestamp = [](std::string_view value) {
        return ruvia::db_expr::value(value).cast(ruvia::db_data_type::timestamp_tz);
    };
    const auto device = Acquisition::column<"device_id">("record").to_expr();
    const auto inRange = (device == sql::uuid(deviceId)) && reportTime.between(timestamp(start), timestamp(end));
    const auto direction = page ? ruvia::order_direction::desc : ruvia::order_direction::asc;
    const auto id = Acquisition::column<"id">("record").to_expr();
    const auto protocol = Acquisition::column<"protocol">("record").to_expr();
    const auto source = Acquisition::column<"source">("record").to_expr();
    const auto functionCode = Acquisition::column<"function_code">("record").to_expr();
    const auto rawPayload = Acquisition::column<"raw_payload_hex">("record").to_expr();
    ruvia::db_query result;
    ruvia::db_query filtered;
    filtered.from(Acquisition::table_name(), "record").where(inRange);
    ruvia::db_query counted;
    counted.select(ruvia::db_expr::count().as("total"));
    if (page) {
        counted.from(Acquisition::table_name(), "record").where(inRange);
        filtered.select({ device, reportTime, id, protocol, source, functionCode, rawPayload })
            .order_by(reportTime, direction)
            .add_order_by(id, direction)
            .limit(static_cast<std::uint64_t>(page->pageSize));
        if (const auto& cursor = requested->cursor) {
            const ruvia::db_tuple key{ reportTime, id };
            const ruvia::db_tuple after{ timestamp(cursor->reportTime), sql::uuid(cursor->id) };
            filtered.and_where(key < after);
            // 同一快照校验锚点，过期或不属于本设备、范围的游标不能当作空页。
            ruvia::db_query anchor;
            anchor.select(id).from(Acquisition::table_name(), "record").where(inRange && (key == after));
            result.where(ruvia::db_predicate::exists(anchor));
        } else {
            filtered.offset(static_cast<std::uint64_t>(page->offset));
        }
    } else {
        filtered.select({ device, reportTime, id }).limit(static_cast<std::uint64_t>(kHistoryRangeRecordLimit + 1));
        counted.from("filtered");
    }
    result.with("filtered", std::move(filtered));

    const auto pointIdCol = Data::column<"point_id">("point").to_expr();
    const auto pointEntry = ruvia::pg_expr::jsonb_build_object({ sql::text("name"), Data::column<"point_name">("point").to_expr(), sql::text("value"), columnarPointJson("point"), sql::text("unit"), Data::column<"unit">("point").to_expr(), sql::text("value_type"), Data::column<"value_type">("point").to_expr(), sql::text("quality"), Data::column<"quality">("point").to_expr() });
    const auto aggregate = ruvia::db_expr::aggregate("jsonb_object_agg", { pointIdCol, pointEntry });
    const auto normalizedValues = ruvia::db_expr::coalesce(
        { page ? aggregate : ruvia::pg_expr::filter(aggregate, pointIdCol.is_not_null()),
          ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }
    );
    const auto pointMatch = (Data::column<"device_id">("point").to_expr() == device) &&
        (Data::column<"report_time">("point").to_expr() == reportTime) &&
        (Data::column<"acquisition_id">("point").to_expr() == id);
    ruvia::pg_query items;
    ruvia::db_query normalized;
    auto wireTime = ruvia::db_expr::call("iot_utc_timestamp", { reportTime });
    if (page) {
        // 先取本页宽列，再逐条按完整采集键查点；不对 point 重复施加整个时间范围。
        normalized.select(normalizedValues.as(kNormalizedValuesColumn)).from(Data::table_name(), "point").where(pointMatch);
        items.from("filtered", "record").join(ruvia::pg_join_type::cross, std::move(normalized), "normalized", {}, { .lateral_ = true });
        // 整秒保持旧格式，其余保留 PostgreSQL 的微秒精度供下一页定位。
        wireTime = ruvia::db_expr::case_when(
            { { ruvia::db_expr::call("date_trunc", { sql::text("second"), reportTime }) == reportTime, wireTime } },
            ruvia::db_expr::call("to_char", { ruvia::pg_expr::at_time_zone(reportTime, "UTC"), sql::text(R"(YYYY-MM-DD"T"HH24:MI:SS.US"Z")") })
        );
    } else {
        // 范围查询批量聚合窄键，最后才读报文等宽列。
        normalized.select({ device, reportTime, id, normalizedValues.as(kNormalizedValuesColumn) })
            .from("filtered", "record")
            .join(ruvia::db_join_type::left, Data::table_name(), "point", pointMatch && Data::column<"report_time">("point").to_expr().between(timestamp(start), timestamp(end)))
            .group_by({ device, reportTime, id });
        result.with("normalized", std::move(normalized));
        const auto recordJoin = (Acquisition::column<"device_id">("record") == Acquisition::column<"device_id">("normalized")) &&
            (Acquisition::column<"report_time">("record") == Acquisition::column<"report_time">("normalized")) &&
            (Acquisition::column<"id">("record") == Acquisition::column<"id">("normalized"));
        items.from("normalized").join(ruvia::db_join_type::inner, Acquisition::table_name(), "record", recordJoin).where(inRange);
    }
    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), id, sql::text("protocol"), protocol, sql::text("reportTime"), wireTime, sql::text("source"), source, sql::text("functionCode"), functionCode, sql::text("values"), ruvia::db_expr::table_column("normalized", kNormalizedValuesColumn), sql::text("rawPayloadHex"), rawPayload });
    const std::array<ruvia::db_order_term, 2> historyOrder{ { { reportTime, direction, ruvia::db_nulls_order::default_ },
                                                              { id, direction, ruvia::db_nulls_order::default_ } } };
    items.select(ruvia::pg_expr::jsonb_agg(item, historyOrder).as("list"));
    result.with("items", std::move(items));
    ruvia::db_query listResult;
    listResult.select(ruvia::db_expr::column("list")).from("items");
    const auto total = ruvia::db_expr::table_column("counted", "total");
    const auto empty = ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
    auto list = ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(listResult), empty });
    if (!page) {
        // 超限时不执行列表子查询，既不读点值也不构造大 JSON。
        list = ruvia::db_expr::case_when({ { total <= sql::integer(kHistoryRangeRecordLimit), list } }, empty);
    }
    // 不分页时整个范围即唯一一页：page 为 1，pageSize 等于返回条数，totalPages 为 0（无记录）或 1。
    const auto bigint = [](std::int64_t value) {
        return ruvia::db_expr::value(value).cast(ruvia::db_data_type::big_int);
    };
    const auto pageNumber = page ? bigint(page->page) : bigint(1);
    const auto pageSize = page ? bigint(page->pageSize) : total;
    const auto totalPages = page ? ruvia::db_expr::call("ceil", { ruvia::db_expr(total).cast(ruvia::db_data_type::numeric) / ruvia::db_expr(pageSize).cast(ruvia::db_data_type::numeric) }).cast(ruvia::db_data_type::big_int)
                                 : ruvia::db_expr::least({ total, bigint(1) });
    const auto payload = ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), pageNumber, sql::text("pageSize"), pageSize, sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text);
    result.select({ payload.as("payload"), total.as("total") }).from(std::move(counted), "counted");
    return result;
}

ruvia::task<ruvia::json_value> DeviceHistoryService::list(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body) {
    const auto& requestedPage = body.get<"page">();
    const auto& requestedPageSize = body.get<"pageSize">();
    co_await DeviceAccessService::require(c, id, DeviceAccessLevel::view);
    const auto start = body.get<"startTime">().view();
    const auto end = body.get<"endTime">().view();
    std::optional<Page> page;
    if (requestedPage) {
        page.emplace(Page{ .page = *requestedPage, .pageSize = *requestedPageSize });
        if (const auto& time = body.get<"cursorReportTime">()) {
            page->cursor = Cursor{ .reportTime = time->view(), .id = body.get<"cursorId">()->view() };
        }
    }

    entities::DeviceHistoryPage result;
    try {
        // 计数即使没有采集记录也返回一行（list 为 []），只有游标校验失败时没有结果行。
        const auto rows = co_await db(c).query(query(id, start, end, page));
        if (rows.empty()) {
            service::common::fail(18002, "历史游标已失效，请按页码重新查询", 400);
        }
        result = ruvia::decode_db_row<entities::DeviceHistoryPage>(rows.front());
    } catch (const ruvia::db_error& error) {
        const auto state = error.sqlstate();
        if (state == "22007" || state == "22008" || state == "22009") {
            service::common::fail(18002, "时间范围格式错误", 400);
        }
        throw;
    }
    if (!page && result.get<"total">() > kHistoryRangeRecordLimit) {
        service::common::fail(18002, "所选时间范围内历史记录超过 " + std::to_string(kHistoryRangeRecordLimit) + " 条，请缩小时间范围", 400);
    }
    // The 50,000-row DB projection includes a JSON index as well as the wire bytes.
    // Keep this larger budget local to history; request bodies retain their normal limits.
    constexpr ruvia::model_parse_options historyBudget{
        .max_array_elements_ = 1024 * 1024,
        .max_representation_bytes_ = 256 * 1024 * 1024,
        .max_scanned_tokens_ = 4 * 1024 * 1024,
    };
    auto payload = ruvia::json_value::parse(std::move(result).take<"payload">(), historyBudget);
    if (!payload) {
        service::common::fail(18002, "历史数据过大，请缩小时间范围或分页查询", 400);
    }
    co_return std::move(*payload);
}

} // namespace service::device
