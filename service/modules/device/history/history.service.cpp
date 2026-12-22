#include "service/modules/device/history/history.service.h"

#include <array>
#include <cstdint>
#include <exception>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_entity_codec.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device_access/device_access.service.h"

namespace service::device {

namespace sql = service::common::database;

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
ruvia::db_query DeviceHistoryService::query(std::string_view deviceId, std::string_view start, std::string_view end, std::optional<Page> page) {
    constexpr std::string_view kNormalizedValuesColumn = "normalized_values";
    using Acquisition = entities::DeviceDataAcquisitionEntity;
    using Data = entities::DeviceDataEntity;
    const auto reportTime = Acquisition::column<"report_time">("record").to_expr();
    const auto timestamp = [](std::string_view value) {
        return ruvia::db_expr::value(value).cast(ruvia::db_data_type::timestamp_tz);
    };
    const auto inRange = (Acquisition::column<"device_id">("record").to_expr() == sql::uuid(deviceId)) && reportTime.between(timestamp(start), timestamp(end));
    const auto direction = page ? ruvia::order_direction::desc : ruvia::order_direction::asc;

    ruvia::db_query counted;
    if (page) {
        counted.select(ruvia::db_expr::count().as("total")).from(Acquisition::table_name(), "record").where(inRange);
    } else {
        ruvia::db_query bounded;
        bounded.select(sql::integer(1)).from(Acquisition::table_name(), "record").where(inRange).limit(static_cast<std::uint64_t>(kHistoryRangeRecordLimit + 1));
        counted.select(ruvia::db_expr::count().as("total")).from(std::move(bounded), "bounded");
    }

    ruvia::db_query countResult;
    countResult.select(ruvia::db_expr::column("total")).from("counted");
    const auto total = ruvia::db_expr::subquery(countResult);

    ruvia::db_query filtered;
    filtered
        .select({ Acquisition::column<"id">("record").to_expr(), Acquisition::column<"device_id">("record").to_expr(), Acquisition::column<"protocol">("record").to_expr(), Acquisition::column<"report_time">("record").to_expr(), Acquisition::column<"source">("record").to_expr(), Acquisition::column<"function_code">("record").to_expr(), Acquisition::column<"raw_payload_hex">("record").to_expr() })
        .from(Acquisition::table_name(), "record")
        .where(inRange)
        .order_by(Acquisition::column<"report_time">("record").to_expr(), direction)
        .add_order_by(Acquisition::column<"id">("record").to_expr(), direction);
    if (page) {
        filtered.limit(static_cast<std::uint64_t>(page->pageSize)).offset(static_cast<std::uint64_t>((page->page - 1) * page->pageSize));
    } else {
        filtered.and_where(total <= sql::integer(kHistoryRangeRecordLimit));
    }

    const auto pointIdCol = Data::column<"point_id">("point").to_expr();
    const auto pointEntry = ruvia::pg_expr::jsonb_build_object({ sql::text("name"), Data::column<"point_name">("point").to_expr(), sql::text("value"), columnarPointJson("point"), sql::text("unit"), Data::column<"unit">("point").to_expr(), sql::text("value_type"), Data::column<"value_type">("point").to_expr(), sql::text("quality"), Data::column<"quality">("point").to_expr() });
    const auto normalizedValues = ruvia::db_expr::coalesce(
        { ruvia::pg_expr::filter(ruvia::db_expr::aggregate("jsonb_object_agg", { pointIdCol, pointEntry }), pointIdCol.is_not_null()),
          ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }
    );
    const auto pointJoinCond = (Data::column<"device_id">("point") == Acquisition::column<"device_id">("filtered")) &&
        (Data::column<"report_time">("point") == Acquisition::column<"report_time">("filtered")) &&
        (Data::column<"acquisition_id">("point") == Acquisition::column<"id">("filtered"));

    ruvia::db_query normalized;
    normalized
        .select({ Acquisition::column<"id">("filtered").to_expr(), Acquisition::column<"protocol">("filtered").to_expr(), Acquisition::column<"report_time">("filtered").to_expr(), Acquisition::column<"source">("filtered").to_expr(), Acquisition::column<"function_code">("filtered").to_expr(), Acquisition::column<"raw_payload_hex">("filtered").to_expr(), normalizedValues.as(kNormalizedValuesColumn) })
        .from("filtered")
        .join(ruvia::db_join_type::left, Data::table_name(), "point", pointJoinCond)
        .group_by({ Acquisition::column<"id">("filtered").to_expr(), Acquisition::column<"protocol">("filtered").to_expr(), Acquisition::column<"report_time">("filtered").to_expr(), Acquisition::column<"source">("filtered").to_expr(), Acquisition::column<"function_code">("filtered").to_expr(), Acquisition::column<"raw_payload_hex">("filtered").to_expr() });

    const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), Acquisition::column<"id">("normalized").to_expr(), sql::text("protocol"), Acquisition::column<"protocol">("normalized").to_expr(), sql::text("reportTime"), ruvia::db_expr::call("iot_utc_timestamp", { Acquisition::column<"report_time">("normalized").to_expr() }), sql::text("source"), Acquisition::column<"source">("normalized").to_expr(), sql::text("functionCode"), Acquisition::column<"function_code">("normalized").to_expr(), sql::text("values"), ruvia::db_expr::table_column("normalized", kNormalizedValuesColumn), sql::text("rawPayloadHex"), ruvia::db_expr::coalesce({ Acquisition::column<"raw_payload_hex">("normalized").to_expr(), ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb) }) });
    const std::array<ruvia::db_order_term, 2> historyOrder{ { ruvia::db_order_term{ Acquisition::column<"report_time">("normalized").to_expr(), direction, ruvia::db_nulls_order::default_ },
                                                              ruvia::db_order_term{ Acquisition::column<"id">("normalized").to_expr(), direction, ruvia::db_nulls_order::default_ } } };
    const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, historyOrder), ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb) });
    // 不分页时整个范围即唯一一页：page 为 1，pageSize 等于返回条数，totalPages 为 0（无记录）或 1。
    const auto bigint = [](std::int64_t value) {
        return ruvia::db_expr::value(value).cast(ruvia::db_data_type::big_int);
    };
    const auto pageNumber = page ? bigint(page->page) : bigint(1);
    const auto pageSize = page ? bigint(page->pageSize) : total;
    const auto totalPages = page ? ruvia::db_expr::call("ceil", { ruvia::db_expr(total).cast(ruvia::db_data_type::numeric) / ruvia::db_expr(pageSize).cast(ruvia::db_data_type::numeric) }).cast(ruvia::db_data_type::big_int)
                                 : ruvia::db_expr::least({ total, bigint(1) });
    const auto payload = ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), pageNumber, sql::text("pageSize"), pageSize, sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text);
    ruvia::db_query result;
    result.with("counted", std::move(counted))
        .with("filtered", std::move(filtered))
        .with("normalized", std::move(normalized))
        .select({ payload.as("payload"), total.as("total") })
        .from("normalized");
    return result;
}

ruvia::task<ruvia::json_value> DeviceHistoryService::list(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body) {
    const auto& requestedPage = body.get<"page">();
    const auto& requestedPageSize = body.get<"pageSize">();
    if (static_cast<bool>(requestedPage) != static_cast<bool>(requestedPageSize)) {
        service::common::fail(service::common::kValidationErrorCode, "page 与 pageSize 须同时传入；同时省略时按时间范围返回全部记录", 400);
    }
    co_await DeviceAccessService::require(c, id, DeviceAccessLevel::view);
    const auto start = body.get<"startTime">().view();
    const auto end = body.get<"endTime">().view();
    const auto page = requestedPage ? std::optional<Page>(Page{ .page = static_cast<std::int64_t>(*requestedPage), .pageSize = static_cast<std::int64_t>(*requestedPageSize) })
                                    : std::nullopt;

    entities::DeviceHistoryPage result;
    try {
        // 无 GROUP BY 的聚合查询即使没有采集记录也返回一行（list 为 []）。
        const auto rows = co_await db(c).query(query(id, start, end, page));
        result = ruvia::decode_db_row<entities::DeviceHistoryPage>(rows.front());
    } catch (const std::exception&) {
        service::common::fail(18002, "时间范围格式错误", 400);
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
