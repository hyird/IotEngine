#include "service/modules/device/history/history.service.h"

#include <algorithm>
#include <array>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/db_result.h>
#include <ruvia/http_date.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/entities/telemetry.entity.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_scope_query.service.h"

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

namespace {

using Type = ruvia::db_data_type;
using Expr = ruvia::db_expr;
using Frame = service::entities::TelemetryFrameEntity;
using Layout = service::entities::TelemetryLayoutEntity;
using message::telemetry::FrameLayout;

// 导出整个范围时分段读取，单段的解析不长时间占用 Worker。
constexpr std::int64_t kRangeChunk = 2000;

Expr timestamp(std::string_view value) {
    return Expr::value(value).cast(Type::timestamp_tz);
}

ruvia::db_predicate inRange(const HistoryRange& range) {
    return (Frame::column<"device_id">("f").to_expr() == sql::uuid(range.deviceId)) && Frame::column<"report_time">("f").to_expr().between(timestamp(range.start), timestamp(range.end));
}

ruvia::db_query countQuery(const HistoryRange& range, std::optional<std::int64_t> limit) {
    ruvia::db_query matching;
    matching.select(Frame::column<"id">("f").to_expr()).from(Frame::table_name(), "f").where(inRange(range));
    if (limit) {
        matching.limit(static_cast<std::uint64_t>(*limit));
    }
    ruvia::db_query result;
    result.select(Expr::count()).from(std::move(matching), "matching");
    return result;
}

ruvia::db_query cursorQuery(const HistoryRange& range, const HistoryCursor& cursor) {
    ruvia::db_query result;
    result.select(Expr::count()).from(Frame::table_name(), "f").where(inRange(range) && Frame::column<"report_time">("f").to_expr() == timestamp(cursor.reportTime) && Frame::column<"id">("f").to_expr() == sql::uuid(cursor.id));
    return result;
}

// 原文只对整包设备均可见的管理端用户开放；归属不明、设备已删除或被撤权均不返回。
Expr rawPackets(const DeviceActor& reader) {
    using Packet = service::entities::TelemetryPacketEntity;
    const auto devices = Packet::column<"device_ids">("packet").to_expr();
    const auto deviceId = Expr::table_column("member", "id").cast(Type::uuid);
    const std::array<ruvia::pg_source_column, 1> columns{ { { .name_ = "id" } } };
    ruvia::pg_query denied;
    denied.select(deviceId)
        .from_function(Expr::call("jsonb_array_elements_text", { devices }), "member", { .columns_ = columns })
        .where(!Expr::binary(deviceId, ruvia::db_binary_operator::in, Expr::subquery(DeviceScopeQuery::visibleIds(reader))).is_true());
    ruvia::db_query shared;
    const auto hex = Expr::call("upper", { Expr::call("encode", { Packet::column<"payload">("packet").to_expr(), sql::text("hex") }) });
    shared.select(ruvia::pg_expr::jsonb_build_array({ hex }))
        .from(Packet::table_name(), "packet")
        .where(Packet::column<"id">("packet").to_expr() == Frame::column<"packet_id">("f").to_expr())
        .and_where(Expr::call("jsonb_array_length", { devices }) > 0)
        .and_where(!ruvia::db_predicate::exists(denied.query()));
    auto legacy = Frame::column<"raw_payloads">("f").to_expr();
    if (!reader.superadmin) {
        // 旧版的 MQTT 历史行没有整包归属信息。
        ruvia::db_query scoped;
        scoped.select(legacy).from(Layout::table_name(), "legacy_layout").where(Layout::column<"id">("legacy_layout").to_expr() == Frame::column<"layout_id">("f").to_expr()).and_where(Layout::column<"protocol">("legacy_layout") != "MQTT");
        legacy = Expr::subquery(scoped);
    }
    const auto packets = Expr::call("telemetry_packet_hex", { Frame::column<"raw_packets">("f").to_expr() });
    return Expr::coalesce({ packets.cast(Type::text), Expr::subquery(shared).cast(Type::text), legacy.cast(Type::text), sql::text("[]") });
}

void selectRecords(ruvia::db_query_builder<Frame>& query, const HistoryRange& range, const HistoryWindow& window, const DeviceActor* reader) {
    const auto time = Frame::column<"report_time">("f").to_expr();
    const auto id = Frame::column<"id">("f").to_expr();
    const auto milliseconds = [](const Expr& value) {
        return Expr::call("round", { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, value) * 1000 }).cast(Type::big_int);
    };
    // 整秒只写到秒，其余保留数据库的微秒精度供下一页定位。
    const auto wireTime = Expr::case_when(
        { { Expr::call("date_trunc", { sql::text("second"), time }) == time, Expr::call("iot_utc_timestamp", { time }) } },
        Expr::call("to_char", { ruvia::pg_expr::at_time_zone(time, "UTC"), sql::text(R"(YYYY-MM-DD"T"HH24:MI:SS.US"Z")") })
    );
    const auto direction = window.ascending ? ruvia::order_direction::asc : ruvia::order_direction::desc;
    query.select({ { "id", id.cast(Type::text) }, { "at", milliseconds(time) }, { "received", milliseconds(Frame::column<"received_at">("f").to_expr()) }, { "report_time", wireTime }, { "layout_id", Frame::column<"layout_id">("f").to_expr().cast(Type::text) }, { "readings", Frame::column<"readings">("f").to_expr().cast(Type::text) }, { "quality", Frame::column<"quality">("f").to_expr().cast(Type::text) }, { "raw_payloads", reader ? rawPackets(*reader) : sql::text("[]") } })
        .where(inRange(range))
        .order_by(time, direction)
        .add_order_by(id, direction)
        .limit(static_cast<std::uint64_t>(window.limit));
    if (window.offset) {
        query.offset(static_cast<std::uint64_t>(window.offset));
    }
    if (window.after) {
        const ruvia::db_tuple key{ time, id };
        const ruvia::db_tuple after{ timestamp(window.after->reportTime), sql::uuid(window.after->id) };
        query.and_where(window.ascending ? key > after : key < after);
    }
}

void append(ruvia::model_boxed_array<HistoryRecordDto>& list, const HistoryRecord& record) {
    const auto& frame = *record.frame;
    const auto& layout = *frame.layout;
    auto& item = list.emplace_back();
    item.set<"id">(frame.id).set<"protocol">(layout.protocol).set<"reportTime">(record.reportTime).set<"source">(layout.source).set<"rawPayloadHex">(ruvia::json_value::parse(record.rawPayloads).value());
    if (layout.functionCode.empty()) {
        item.set_null<"functionCode">();
    } else {
        item.set<"functionCode">(layout.functionCode);
    }
    auto& values = item.ensure<"values">();
    for (std::uint32_t ordinal = 0; ordinal < frame.size(); ++ordinal) {
        const message::telemetry::Reading reading{ record.frame, ordinal };
        values.insert_or_assign(reading.point().get<"id">().view(), message::telemetry::framePoint(reading));
    }
}

ruvia::task<service::common::Result<HistoryPageDto>> readPage(ruvia::db_executor database, HistoryRange range, const DeviceHistoryQuery& body, const DeviceActor& reader) {
    const auto page = service::common::tryNormalizePage(*body.get<"page">(), *body.get<"pageSize">());
    if (!page) {
        co_return service::common::err(page.error());
    }
    HistoryWindow window{ .limit = page->pageSize, .offset = page->offset, .after = {} };
    if (const auto& cursorTime = body.get<"cursorReportTime">()) {
        window.offset = 0;
        window.after = HistoryCursor{ cursorTime->view(), body.get<"cursorId">()->view() };
        // 过期或不属于本设备、范围的游标不能当作空页。
        const auto anchor = co_await database.query(cursorQuery(range, *window.after));
        if (anchor.front()[0].as<std::int64_t>().value() == 0) {
            co_return service::common::err(18002, "历史游标已失效，请按页码重新查询", 400);
        }
    }
    const auto total = co_await DeviceHistoryService::count(database, range);
    HistoryPageDto result;
    auto& list = result.ensure<"list">();
    for (const auto& record : co_await DeviceHistoryService::records(database, range, window, &reader)) {
        append(list, record);
    }
    result.set<"total">(total).set<"page">(page->page).set<"pageSize">(page->pageSize).set<"totalPages">((total + page->pageSize - 1) / page->pageSize);
    co_return result;
}

// 不分页时整个范围即唯一一页，按时间升序返回。先限量计数，超限时不读取点值。
ruvia::task<service::common::Result<HistoryPageDto>> readRange(ruvia::db_executor database, HistoryRange range, const DeviceActor& reader) {
    const auto total = co_await DeviceHistoryService::count(database, range, kHistoryRangeRecordLimit + 1);
    if (total > kHistoryRangeRecordLimit) {
        co_return service::common::err(18002, "所选时间范围内历史记录超过 " + std::to_string(kHistoryRangeRecordLimit) + " 条，请缩小时间范围", 400);
    }
    HistoryPageDto result;
    auto& list = result.ensure<"list">();
    list.reserve(static_cast<std::size_t>(total));
    HistoryRecord last;
    HistoryWindow window{ .ascending = true, .limit = kRangeChunk, .after = {} };
    bool more = total > 0;
    while (more) {
        auto records = co_await DeviceHistoryService::records(database, range, window, &reader);
        for (const auto& record : records) {
            append(list, record);
        }
        more = records.size() == static_cast<std::size_t>(kRangeChunk);
        if (more) {
            last = std::move(records.back());
            window.after = HistoryCursor{ last.reportTime, last.frame->id };
        }
    }
    const auto count = static_cast<std::int64_t>(list.size());
    result.set<"total">(count).set<"page">(1).set<"pageSize">(count).set<"totalPages">((std::min)(count, std::int64_t{ 1 }));
    co_return result;
}

} // namespace

ruvia::task<std::int64_t> DeviceHistoryService::count(ruvia::db_executor database, HistoryRange range, std::optional<std::int64_t> limit) {
    const auto rows = co_await database.query(countQuery(range, limit));
    co_return rows.front()[0].as<std::int64_t>().value();
}

ruvia::task<std::vector<FrameLayout>> DeviceHistoryService::layouts(ruvia::db_executor database, std::span<const std::string_view> ids) {
    auto query = database.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<Layout>().query_builder();
    query.where(Layout::column<"id">().in(ids));
    std::vector<FrameLayout> result;
    for (auto& row : co_await query.get_many()) {
        auto& layout = result.emplace_back();
        layout.points = ruvia::parse_json<message::telemetry::LayoutPoints>(row.get<"points">()).value();
        layout.functionCode = row.has_value<"function_code">() ? row.get<"function_code">() : std::string{};
        layout.modelId = row.has_value<"model_id">() ? row.get<"model_id">() : std::string{};
        layout.id = std::move(row).take<"id">();
        layout.protocol = std::move(row).take<"protocol">();
        layout.source = std::move(row).take<"source">();
    }
    co_return result;
}

ruvia::task<std::vector<HistoryRecord>> DeviceHistoryService::records(ruvia::db_executor database, HistoryRange range, HistoryWindow window, const DeviceActor* reader) {
    auto query = database.repository<Frame>().query_builder("f");
    selectRecords(query, range, window, reader);
    auto rows = co_await query.get_many<entities::HistoryFrameRow>();
    std::vector<std::string_view> ids;
    for (const auto& row : rows) {
        if (std::ranges::find(ids, std::string_view(row.get<"layout_id">())) == ids.end()) {
            ids.push_back(row.get<"layout_id">());
        }
    }
    std::map<std::string, std::shared_ptr<const FrameLayout>, std::less<>> known;
    if (!ids.empty()) {
        for (auto& layout : co_await layouts(database, ids)) {
            auto id = layout.id;
            known.emplace(std::move(id), std::make_shared<const FrameLayout>(std::move(layout)));
        }
    }
    std::vector<HistoryRecord> result;
    result.reserve(rows.size());
    for (auto& row : rows) {
        const auto layout = known.find(row.get<"layout_id">());
        if (layout == known.end()) {
            throw std::runtime_error("telemetry layout is missing");
        }
        auto frame = std::make_shared<message::telemetry::Frame>();
        frame->deviceId = range.deviceId;
        frame->at = row.get<"at">();
        frame->receivedAt = row.get<"received">();
        frame->layout = layout->second;
        frame->restore(row.get<"readings">(), row.has_value<"quality">() ? std::string_view(row.get<"quality">()) : std::string_view{});
        frame->id = std::move(row).take<"id">();
        result.push_back({ .frame = std::move(frame), .reportTime = std::move(row).take<"report_time">(), .rawPayloads = std::move(row).take<"raw_payloads">() });
    }
    co_return result;
}

ruvia::task<service::common::Result<HistoryPageDto>> DeviceHistoryService::list(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body) {
    if (auto access = co_await DeviceAccessService::require(c, id, DeviceAccessLevel::view); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const auto reader = co_await DeviceAccessService::actor(c);
    if (!reader) {
        co_return service::common::err(reader.error());
    }
    const HistoryRange range{ id, body.get<"startTime">().view(), body.get<"endTime">().view() };
    try {
        co_return co_await (body.get<"page">() ? readPage(db(c), range, body, *reader) : readRange(db(c), range, *reader));
    } catch (const ruvia::db_error& error) {
        const auto state = error.sqlstate();
        if (state == "22007" || state == "22008" || state == "22009") {
            co_return service::common::err(18002, "时间范围格式错误", 400);
        }
        throw;
    }
}

} // namespace service::device
