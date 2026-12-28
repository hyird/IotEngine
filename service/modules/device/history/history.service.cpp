#include "service/modules/device/history/history.service.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include <ruvia/db_entity_codec.h>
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
using FrameRows = ruvia::entity_rows<entities::HistoryFrameRow>;
using Layouts = std::map<std::string, std::shared_ptr<const FrameLayout>, std::less<>>;

// 导出整个范围时分段读取，单段的解析不长时间占用 Worker。
constexpr std::int64_t kRangeChunk = 2000;

Expr timestamp(std::string_view value) {
    return Expr::value(value).cast(Type::timestamp_tz);
}

ruvia::db_predicate inRange(const HistoryRange& range) {
    return (Frame::column<"device_id">("f").to_expr() == sql::uuid(range.deviceId)) && Frame::column<"report_time">("f").to_expr().between(timestamp(range.start), timestamp(range.end));
}

// 分块多时，JIT 编译可能比查询本身更慢。与首条查询一起发送，提交或回滚后自动恢复池连接设置。
ruvia::task<ruvia::db_rows> startHistoryRead(ruvia::db_transaction& tx, const ruvia::db_query& query) {
    auto pipeline = tx.pipeline();
    pipeline.execute(entities::kDisableHistoryJit);
    pipeline.query(query);
    auto results = co_await pipeline.flush();
    co_return std::move(results.back()).take_rows();
}

ruvia::db_query pageCount(const HistoryRange& range, const std::optional<HistoryCursor>& cursor) {
    ruvia::db_query count;
    count.select(Expr::count()).from(Frame::table_name(), "f").where(inRange(range));
    if (!cursor) {
        return count;
    }
    // 只在完整主键命中时返回范围总数，区分失效游标和有效的末行。
    ruvia::db_query checked;
    checked.select(Expr::subquery(count))
        .from(Frame::table_name(), "f")
        .where(inRange(range))
        .and_where(Frame::column<"report_time">("f").to_expr() == Expr::value(cursor->reportTime))
        .and_where(Frame::column<"id">("f").to_expr() == Expr::value(cursor->id));
    return checked;
}

// 跳页只在主键上跳过记录，取目标页前一条的完整排序键，不读取点值或报文。
ruvia::db_query pageAnchor(const HistoryRange& range, ruvia::order_direction direction, std::int64_t skip) {
    const auto time = Frame::column<"report_time">("f").to_expr();
    const auto id = Frame::column<"id">("f").to_expr();
    ruvia::db_query anchor;
    anchor.select({ time, id })
        .from(Frame::table_name(), "f")
        .where(inRange(range))
        .order_by(time, direction)
        .add_order_by(id, direction)
        .offset(static_cast<std::uint64_t>(skip - 1))
        .limit(1);
    return anchor;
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
    const auto singlePacket = [](const Expr& payload) {
        return ruvia::pg_expr::jsonb_build_array({ Expr::call("upper", { Expr::call("encode", { payload, sql::text("hex") }) }) });
    };
    ruvia::db_query shared;
    shared.select(singlePacket(Packet::column<"payload">("packet").to_expr()))
        .from(Packet::table_name(), "packet")
        .where(Packet::column<"id">("packet").to_expr() == Frame::column<"packet_id">("f").to_expr())
        .and_where(Expr::call("jsonb_array_length", { devices }) > 0)
        .and_where(!ruvia::db_predicate::exists(denied.query()));
    auto legacy = Frame::column<"raw_payloads">("f").to_expr();
    if (!reader.superadmin) {
        // 旧版的 MQTT 历史行没有整包归属信息。
        ruvia::db_query scoped;
        scoped.select(legacy).from(Layout::table_name(), "legacy_layout").where(legacy.is_not_null()).and_where(Layout::column<"id">("legacy_layout").to_expr() == Frame::column<"layout_id">("f").to_expr()).and_where(Layout::column<"protocol">("legacy_layout") != "MQTT");
        legacy = Expr::subquery(scoped);
    }
    // 单包不必逐行执行 unnest、排序和 jsonb_agg；分片仍按原顺序合并。
    const auto raw = Frame::column<"raw_packets">("f").to_expr();
    const auto first = ruvia::pg_expr::subscript(raw, Expr::call("array_lower", { raw, sql::integer(1) }));
    const auto packets = Expr::case_when(
        { { Expr::call("cardinality", { raw }) == 1 && Expr::call("array_ndims", { raw }) == 1, singlePacket(first) } },
        Expr::call("telemetry_packet_hex", { raw })
    );
    return Expr::coalesce({ packets.cast(Type::text), Expr::subquery(shared).cast(Type::text), legacy.cast(Type::text), sql::text("[]") });
}

void selectRecords(auto& query, const HistoryRange& range, ruvia::order_direction direction, std::int64_t limit, const std::optional<HistoryCursor>& cursor, const DeviceActor* reader) {
    const auto time = Frame::column<"report_time">("f").to_expr();
    const auto id = Frame::column<"id">("f").to_expr();
    query.select({ { "id", id }, { "report_time", time }, Frame::column<"received_at">("f").select(), { "layout_id", Frame::column<"layout_id">("f").to_expr().cast(Type::text) }, { "readings", Frame::column<"readings">("f").to_expr().cast(Type::text) }, { "quality", Frame::column<"quality">("f").to_expr().cast(Type::text) }, { "raw_payloads", reader ? rawPackets(*reader) : sql::text("[]") } })
        .where(inRange(range))
        .order_by(time, direction)
        .add_order_by(id, direction)
        .limit(static_cast<std::uint64_t>(limit));
    if (cursor) {
        // TimescaleDB 用单列时间条件排除分块和压缩批；元组比较保留同一微秒的其他采集。
        const auto at = Expr::value(cursor->reportTime);
        const ruvia::db_tuple key{ time, id };
        const ruvia::db_tuple after{ at, Expr::value(cursor->id) };
        if (direction == ruvia::order_direction::asc) {
            query.and_where(time >= at).and_where(key > after);
        } else {
            query.and_where(time <= at).and_where(key < after);
        }
    }
}

// 布局按内容寻址，只在本次请求内跨段复用。
ruvia::task<void> loadLayouts(ruvia::db_executor database, const FrameRows& rows, Layouts& known) {
    std::vector<std::string_view> missing;
    for (const auto& row : rows) {
        const auto [it, inserted] = known.try_emplace(row.get<"layout_id">());
        if (inserted) {
            missing.push_back(it->first);
        }
    }
    if (missing.empty()) {
        co_return;
    }
    auto layouts = co_await DeviceHistoryService::layouts(database, missing);
    if (layouts.size() != missing.size()) {
        throw std::runtime_error("telemetry layout is missing");
    }
    for (auto& layout : layouts) {
        auto& slot = known.at(layout.id);
        slot = std::make_shared<const FrameLayout>(std::move(layout));
    }
}

HistoryRecord restoreRecord(std::string_view deviceId, entities::HistoryFrameRow& row, const Layouts& known) {
    // 保持原 SQL round(epoch * 1000) 的半毫秒远离零舍入。
    const auto milliseconds = [](ruvia::utc_microseconds time) {
        const auto us = time.time_since_epoch().count();
        return us / 1000 + (us % 1000 >= 500) - (us % 1000 <= -500);
    };
    auto frame = std::make_shared<message::telemetry::Frame>();
    frame->deviceId = deviceId;
    frame->id = row.get<"id">().to_string();
    frame->at = milliseconds(row.get<"report_time">());
    frame->receivedAt = milliseconds(row.get<"received_at">());
    frame->layout = known.at(row.get<"layout_id">());
    frame->reserve(frame->layout->points.size());
    frame->restore(row.get<"readings">(), row.has_value<"quality">() ? std::string_view(row.get<"quality">()) : std::string_view{});
    return { .frame = std::move(frame), .reportTime = row.get<"report_time">(), .rawPayloads = std::move(row).take<"raw_payloads">() };
}

void append(ruvia::model_boxed_array<HistoryRecordDto>& list, HistoryRecord& record) {
    const auto& frame = *record.frame;
    const auto& layout = *frame.layout;
    auto& item = list.emplace_back();
    const auto precision = std::chrono::floor<std::chrono::seconds>(record.reportTime) == record.reportTime ? ruvia::rfc3339_subsecond_precision::seconds : ruvia::rfc3339_subsecond_precision::microseconds;
    item.set<"id">(frame.id).set<"protocol">(layout.protocol).set<"reportTime">(ruvia::format_rfc3339_utc(record.reportTime, precision).value()).set<"source">(layout.source).set<"rawPayloadHex">(ruvia::json_value::parse(std::move(record.rawPayloads)).value());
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
    std::optional<HistoryCursor> cursor;
    if (const auto& time = body.get<"cursorReportTime">()) {
        cursor = HistoryCursor{ ruvia::parse_rfc3339_utc(time->view()).value(), ruvia::uuid{ body.get<"cursorId">()->view() } };
    }
    auto data = co_await DeviceHistoryService::page(database, range, *page, &reader, cursor);
    if (!data) {
        co_return service::common::err(std::move(data.error()));
    }
    HistoryPageDto result;
    auto& list = result.ensure<"list">();
    list.reserve(data->records.size());
    for (auto& record : data->records) {
        append(list, record);
    }
    result.set<"total">(data->total).set<"page">(page->page).set<"pageSize">(page->pageSize).set<"totalPages">((data->total + page->pageSize - 1) / page->pageSize);
    co_return result;
}

// 不分页时整个范围即唯一一页，按时间升序返回。先限量计数，超限时不读取点值。
ruvia::task<service::common::Result<HistoryPageDto>> readRange(ruvia::db_executor database, HistoryRange range, const DeviceActor& reader) {
    ruvia::db_query matching;
    matching.select(Frame::column<"id">("f").to_expr()).from(Frame::table_name(), "f").where(inRange(range)).limit(kHistoryRangeRecordLimit + 1);
    ruvia::db_query counted;
    counted.select(Expr::count()).from(std::move(matching), "matching");
    // 每段独立借用连接，解析点值和加载布局时不占用历史查询的事务槽位。
    const auto read = [&database](const ruvia::db_query& query) {
        return database.in_transaction(
            [&query](ruvia::db_transaction& tx) {
                return startHistoryRead(tx, query);
            },
            ruvia::db_transaction_options{ .access_mode_ = ruvia::db_transaction_access_mode::read_only }
        );
    };
    const auto counts = co_await read(counted);
    const auto total = counts.front()[0].as<std::int64_t>().value();
    const auto tooMany = [] {
        return service::common::err(18002, "所选时间范围内历史记录超过 " + std::to_string(kHistoryRangeRecordLimit) + " 条，请缩小时间范围", 400);
    };
    if (total > kHistoryRangeRecordLimit) {
        co_return tooMany();
    }
    HistoryPageDto result;
    auto& list = result.ensure<"list">();
    list.reserve(static_cast<std::size_t>(total));
    Layouts known;
    std::optional<HistoryCursor> cursor;
    while (total > 0) {
        auto query = database.repository<Frame>().query_builder("f");
        // 预计最后一段多取一条，避免整段结束时再发空查询，也检测计数后的补传。
        const auto limit = total - static_cast<std::int64_t>(list.size()) <= kRangeChunk ? kRangeChunk + 1 : kRangeChunk;
        selectRecords(query, range, ruvia::order_direction::asc, limit, cursor, &reader);
        auto rows = ruvia::decode_db_rows<entities::HistoryFrameRow>(co_await read(query.query()));
        if (list.size() + rows.size() > static_cast<std::size_t>(kHistoryRangeRecordLimit)) {
            co_return tooMany();
        }
        co_await loadLayouts(database, rows, known);
        for (auto& row : rows) {
            auto record = restoreRecord(range.deviceId, row, known);
            append(list, record);
        }
        if (rows.size() < static_cast<std::size_t>(limit)) {
            break;
        }
        cursor = HistoryCursor{ rows.back().get<"report_time">(), rows.back().get<"id">() };
    }
    const auto count = static_cast<std::int64_t>(list.size());
    result.set<"total">(count).set<"page">(1).set<"pageSize">(count).set<"totalPages">((std::min)(count, std::int64_t{ 1 }));
    co_return result;
}

} // namespace

ruvia::task<service::common::Result<HistoryPage>> DeviceHistoryService::page(ruvia::db_executor database, HistoryRange range, service::common::Page pagination, const DeviceActor* reader, std::optional<HistoryCursor> cursor) {
    HistoryPage result;
    auto direction = ruvia::order_direction::desc;
    // 从较近的一端定位页边界。计数、定位和取页必须在同一快照，否则并发写入会移动反向偏移。
    auto rows = co_await database.in_transaction(
        [&](ruvia::db_transaction& tx) -> ruvia::task<FrameRows> {
            const auto count = co_await startHistoryRead(tx, pageCount(range, cursor));
            if (count.empty()) {
                co_return FrameRows{};
            }
            result.total = count.front()[0].as<std::int64_t>().value();
            auto limit = pagination.pageSize;
            auto after = cursor;
            if (!cursor) {
                if (pagination.offset >= result.total) {
                    co_return FrameRows{};
                }
                const auto remaining = result.total - pagination.offset;
                limit = (std::min)(limit, remaining);
                const auto tail = remaining - limit;
                if (tail < pagination.offset) {
                    direction = ruvia::order_direction::asc;
                }
                const auto skip = (std::min)(pagination.offset, tail);
                if (skip > 0) {
                    const auto anchor = co_await tx.query(pageAnchor(range, direction, skip));
                    after = HistoryCursor{ anchor.front()[0].as<ruvia::utc_microseconds>().value(), anchor.front()[1].as<ruvia::uuid>().value() };
                }
            }
            auto query = tx.repository<Frame>().query_builder("f");
            selectRecords(query, range, direction, limit, after, reader);
            co_return co_await query.get_many<entities::HistoryFrameRow>();
        },
        ruvia::db_transaction_options{ .isolation_ = ruvia::db_transaction_isolation::repeatable_read, .access_mode_ = ruvia::db_transaction_access_mode::read_only }
    );
    if (cursor && result.total == 0) {
        co_return service::common::err(18002, "历史游标已失效，请按页码重新查询", 400);
    }
    Layouts known;
    co_await loadLayouts(database, rows, known);
    result.records.reserve(rows.size());
    for (auto& row : rows) {
        result.records.push_back(restoreRecord(range.deviceId, row, known));
    }
    if (direction == ruvia::order_direction::asc) {
        std::ranges::reverse(result.records);
    }
    co_return result;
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
