#include "service/modules/device/history/history.service.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_entity_codec.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/db_result.h>
#include <ruvia/decimal_text.h>
#include <ruvia/http_date.h>
#include <ruvia/json_codec.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/entities/telemetry.entity.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_scope_query.service.h"

namespace service::device {

namespace sql = service::common::database;

namespace {

[[nodiscard]] bool appendRawPacketsHexJson(std::string& out, std::string_view pgByteaArray) {
    const auto isSpace = [](char ch) noexcept {
        return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n';
    };
    while (!pgByteaArray.empty() && isSpace(pgByteaArray.front())) {
        pgByteaArray.remove_prefix(1);
    }
    while (!pgByteaArray.empty() && isSpace(pgByteaArray.back())) {
        pgByteaArray.remove_suffix(1);
    }
    if (pgByteaArray.starts_with('[')) {
        const auto eq = pgByteaArray.find('=');
        if (eq == std::string_view::npos) {
            throw std::runtime_error("invalid PostgreSQL bytea array bounds");
        }
        pgByteaArray.remove_prefix(eq + 1);
        while (!pgByteaArray.empty() && isSpace(pgByteaArray.front())) {
            pgByteaArray.remove_prefix(1);
        }
    }
    if (pgByteaArray.size() < 2 || pgByteaArray.front() != '{' || pgByteaArray.back() != '}') {
        throw std::runtime_error("invalid PostgreSQL bytea array literal");
    }

    const auto rollbackPos = out.size();
    out.push_back('[');
    std::size_t count = 0;

    const auto appendByteaHex = [](std::string& dst, std::string_view literal) {
        constexpr std::string_view whitespace = " \t\r\n";
        if (literal.size() >= 2 && literal[0] == '\\' && (literal[1] == 'x' || literal[1] == 'X')) {
            std::size_t pos = 2;
            while (pos < literal.size()) {
                if (whitespace.find(literal[pos]) != std::string_view::npos) {
                    ++pos;
                    continue;
                }
                const int high = ruvia::decode_hex_nibble(literal[pos]);
                if (high < 0 || pos + 1 >= literal.size()) {
                    throw std::runtime_error("malformed PostgreSQL bytea hex literal");
                }
                const int low = ruvia::decode_hex_nibble(literal[pos + 1]);
                if (low < 0) {
                    throw std::runtime_error("malformed PostgreSQL bytea hex literal");
                }
                dst.push_back(ruvia::upper_hex_digit(high));
                dst.push_back(ruvia::upper_hex_digit(low));
                pos += 2;
            }
            return;
        }
        for (std::size_t pos = 0; pos < literal.size();) {
            const auto byte = static_cast<unsigned char>(literal[pos]);
            if (byte != '\\') {
                dst.push_back(ruvia::upper_hex_digit(byte >> 4));
                dst.push_back(ruvia::upper_hex_digit(byte & 0x0F));
                ++pos;
                continue;
            }
            if (pos + 1 < literal.size() && literal[pos + 1] == '\\') {
                dst.append("5C");
                pos += 2;
                continue;
            }
            if (pos + 3 < literal.size() &&
                literal[pos + 1] >= '0' && literal[pos + 1] <= '3' &&
                literal[pos + 2] >= '0' && literal[pos + 2] <= '7' &&
                literal[pos + 3] >= '0' && literal[pos + 3] <= '7') {
                const auto octal = static_cast<unsigned int>((literal[pos + 1] - '0') * 64 + (literal[pos + 2] - '0') * 8 + (literal[pos + 3] - '0'));
                dst.push_back(ruvia::upper_hex_digit(static_cast<int>(octal >> 4)));
                dst.push_back(ruvia::upper_hex_digit(static_cast<int>(octal & 0x0F)));
                pos += 4;
                continue;
            }
            throw std::runtime_error("malformed PostgreSQL bytea escape literal");
        }
    };

    try {
        for (std::size_t i = 0; i < pgByteaArray.size();) {
            const char ch = pgByteaArray[i];
            if (ch == '{' || ch == '}' || ch == ',' || isSpace(ch)) {
                ++i;
                continue;
            }
            if (count++ > 0) {
                out.push_back(',');
            }
            if (ch == '"') {
                ++i;
                if (i + 3 <= pgByteaArray.size() && pgByteaArray[i] == '\\' && pgByteaArray[i + 1] == '\\' &&
                    (pgByteaArray[i + 2] == 'x' || pgByteaArray[i + 2] == 'X')) {
                    std::size_t p = i + 3;
                    bool pureHex = true;
                    while (p < pgByteaArray.size() && pgByteaArray[p] != '"') {
                        if (ruvia::decode_hex_nibble(pgByteaArray[p]) < 0) {
                            pureHex = false;
                            break;
                        }
                        ++p;
                    }
                    if (pureHex && p < pgByteaArray.size() && ((p - (i + 3)) % 2 == 0)) {
                        out.push_back('"');
                        const auto hexLen = p - (i + 3);
                        const auto dstOffset = out.size();
                        out.resize(dstOffset + hexLen);
                        char* dst = out.data() + dstOffset;
                        const char* src = pgByteaArray.data() + i + 3;
                        for (std::size_t k = 0; k < hexLen; ++k) {
                            const char c = src[k];
                            dst[k] = (c >= 'a' && c <= 'f') ? static_cast<char>(c - ('a' - 'A')) : c;
                        }
                        out.push_back('"');
                        i = p + 1;
                        continue;
                    }
                }
                std::string unescaped;
                while (i < pgByteaArray.size() && pgByteaArray[i] != '"') {
                    if (pgByteaArray[i] == '\\') {
                        ++i;
                        if (i >= pgByteaArray.size()) {
                            throw std::runtime_error("unterminated escape in PostgreSQL bytea array");
                        }
                    }
                    unescaped.push_back(pgByteaArray[i++]);
                }
                if (i >= pgByteaArray.size()) {
                    throw std::runtime_error("unterminated quote in PostgreSQL bytea array");
                }
                ++i;
                out.push_back('"');
                appendByteaHex(out, unescaped);
                out.push_back('"');
                continue;
            }

            const std::size_t start = i;
            while (i < pgByteaArray.size() && pgByteaArray[i] != ',' && pgByteaArray[i] != '}' &&
                   pgByteaArray[i] != '{' && !isSpace(pgByteaArray[i])) {
                ++i;
            }
            const auto token = pgByteaArray.substr(start, i - start);
            if (token.size() == 4 &&
                (token[0] == 'N' || token[0] == 'n') &&
                (token[1] == 'U' || token[1] == 'u') &&
                (token[2] == 'L' || token[2] == 'l') &&
                (token[3] == 'L' || token[3] == 'l')) {
                out.append("null");
            } else {
                out.push_back('"');
                appendByteaHex(out, token);
                out.push_back('"');
            }
        }
    } catch (...) {
        out.resize(rollbackPos);
        throw;
    }

    if (count == 0) {
        out.resize(rollbackPos);
        return false;
    }
    out.push_back(']');
    return true;
}

} // namespace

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

std::optional<ruvia::utc_microseconds> DeviceHistoryService::tryParseUtcBound(std::string_view text) noexcept {
    // 0000 年在 ISO 8601 与 PostgreSQL BC 纪元间相差一年，超过 6 位小数在 PostgreSQL 中会舍入而非截断；
    // 这两类边缘输入仍交由数据库解析，常规四位正年份 RFC 3339 时间戳直接绑定强类型参数以启用计划期分块裁剪。
    if (text.size() < 20 || text.starts_with("0000")) {
        return std::nullopt;
    }
    std::size_t zonePos = 19;
    if (text[19] == '.') {
        std::size_t digits = 0;
        while (20 + digits < text.size() && std::isdigit(static_cast<unsigned char>(text[20 + digits]))) {
            ++digits;
        }
        if (digits == 0 || digits > 6) {
            return std::nullopt;
        }
        zonePos = 20 + digits;
    }
    if (zonePos >= text.size()) {
        return std::nullopt;
    }
    const char zone = text[zonePos];
    if (zone != 'Z' && zone != 'z' && zone != '+' && zone != '-') {
        return std::nullopt;
    }
    return ruvia::parse_rfc3339_utc(text);
}

std::optional<std::string> DeviceHistoryService::encodeRawPacketsHexJson(std::string_view pgByteaArray) {
    std::string json;
    json.reserve(pgByteaArray.size() + 2);
    if (!appendRawPacketsHexJson(json, pgByteaArray)) {
        return std::nullopt;
    }
    return json;
}

namespace {

using Type = ruvia::db_data_type;
using Expr = ruvia::db_expr;
using Frame = service::entities::TelemetryFrameEntity;
using Layout = service::entities::TelemetryLayoutEntity;
using Packet = service::entities::TelemetryPacketEntity;
using message::telemetry::FrameLayout;
using FrameRows = ruvia::entity_rows<entities::HistoryFrameRow>;
using PointFrameRows = ruvia::entity_rows<entities::HistoryPointFrameRow>;
using Layouts = std::map<std::string, std::shared_ptr<const FrameLayout>, std::less<>>;
using SharedPackets = std::map<ruvia::uuid, std::optional<std::string>>;

// 导出整个范围时分段读取，兼顾减少事务往返与避免单段长时间占用连接槽位。
constexpr std::int64_t kRangeChunk = 10000;
// 跨多块深跳页阈值，超过时一次完成每分块计数与目标分块锚点定位。
constexpr std::int64_t kChunkSeekSkipThreshold = 20000;
// 跨长周期倒序翻页时先探测近期窗口（约 2~3 个 7 天分块），避免为几十条记录规划上百个分块。
constexpr auto kRecentProbeWindow = std::chrono::days(14);
constexpr std::size_t kSharedPacketBatchSize = 512;

struct ParsedRange final {
    std::string_view deviceId;
    std::string_view rawStart;
    std::string_view rawEnd;
    std::optional<ruvia::utc_microseconds> start;
    std::optional<ruvia::utc_microseconds> end;
    bool endExclusive{};

    [[nodiscard]] bool knownEmpty() const noexcept {
        return start && end && *start > *end && ruvia::uuid::try_parse(deviceId).has_value();
    }

    [[nodiscard]] bool canChunkSeek() const noexcept {
        return start && end && !endExclusive && (*end - *start > std::chrono::hours(24));
    }
};

ParsedRange parseRange(const HistoryRange& range) noexcept {
    return ParsedRange{
        .deviceId = range.deviceId,
        .rawStart = range.start,
        .rawEnd = range.end,
        .start = DeviceHistoryService::tryParseUtcBound(range.start),
        .end = DeviceHistoryService::tryParseUtcBound(range.end),
        .endExclusive = false,
    };
}

std::optional<ParsedRange> makeDescProbeRange(
    const ParsedRange& range,
    const std::optional<HistoryCursor>& cursor
) noexcept {
    if (!range.start || !range.end || range.endExclusive) {
        return std::nullopt;
    }
    const auto effectiveUpper = cursor ? (std::min)(*range.end, cursor->reportTime) : *range.end;
    if (effectiveUpper <= *range.start || (effectiveUpper - *range.start <= kRecentProbeWindow)) {
        return std::nullopt;
    }
    ParsedRange probe = range;
    probe.start = effectiveUpper - kRecentProbeWindow;
    probe.end = effectiveUpper;
    probe.endExclusive = false;
    return probe;
}

Expr timestamp(std::string_view value) {
    return Expr::value(value).cast(Type::timestamp_tz);
}

ruvia::db_predicate inRange(const ParsedRange& range) {
    const auto time = Frame::column<"report_time">("f").to_expr();
    const auto lower = range.start ? Expr::value(*range.start) : timestamp(range.rawStart);
    const auto upper = range.end ? Expr::value(*range.end) : timestamp(range.rawEnd);
    return (Frame::column<"device_id">("f").to_expr() == sql::uuid(range.deviceId)) &&
        (time >= lower) &&
        (range.endExclusive ? (time < upper) : (time <= upper));
}

// 分块多时关闭 JIT、强制每次绑定具体时间窗口做分块裁剪与约束消除，并避免误启动并行后台进程。
void configureHistorySession(ruvia::db_pipeline& pipeline) {
    pipeline.execute(entities::kDisableHistoryJit)
        .execute(entities::kHistoryForceCustomPlan)
        .execute(entities::kHistoryDisableParallel);
}

ruvia::task<ruvia::db_rows> startHistoryRead(ruvia::db_transaction& tx, const ruvia::db_query& query) {
    auto pipeline = tx.pipeline();
    configureHistorySession(pipeline);
    pipeline.query(query);
    auto results = co_await pipeline.flush();
    co_return std::move(results.back()).take_rows();
}

ruvia::db_query pageCount(const ParsedRange& range, const std::optional<HistoryCursor>& cursor) {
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

ruvia::db_query rangeBoundedCount(const ParsedRange& range) {
    ruvia::db_query matching;
    matching.select(sql::integer(1))
        .from(Frame::table_name(), "f")
        .where(inRange(range))
        .limit(static_cast<std::uint64_t>(kHistoryRangeRecordLimit + 1));
    ruvia::db_query counted;
    counted.select(Expr::count()).from(std::move(matching), "matching");
    return counted;
}

ruvia::db_query chunkCountsQuery(const ParsedRange& range) {
    const auto tableOid = Expr::table_column("f", "tableoid");
    ruvia::db_query counts;
    counts.select({ tableOid.cast(Type::big_int).as("oid"), Expr::count().as("cnt") })
        .from(Frame::table_name(), "f")
        .where(inRange(range))
        .group_by({ tableOid });
    return counts;
}

// 跳页只在主键上跳过记录，取目标页前一条的完整排序键，不读取点值或报文。
ruvia::db_query pageAnchor(const ParsedRange& range, ruvia::order_direction direction, std::int64_t skip) {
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

void applyRecordWindow(
    ruvia::db_query& query,
    const ParsedRange& range,
    ruvia::order_direction direction,
    std::int64_t limit,
    const std::optional<HistoryCursor>& cursor
) {
    const auto time = Frame::column<"report_time">("f").to_expr();
    const auto id = Frame::column<"id">("f").to_expr();
    query.from(Frame::table_name(), "f")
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

// 仅查询本表列，不在超表各分块上复制共享报文授权子查询与布局关联。
ruvia::db_query selectAdminRecordsQuery(
    const ParsedRange& range,
    ruvia::order_direction direction,
    std::int64_t limit,
    const std::optional<HistoryCursor>& cursor
) {
    ruvia::db_query query;
    query.select({
        { "id", Frame::column<"id">("f").to_expr() },
        { "report_time", Frame::column<"report_time">("f").to_expr() },
        Frame::column<"received_at">("f").select(),
        { "layout_id", Frame::column<"layout_id">("f").to_expr().cast(Type::text) },
        { "readings", Frame::column<"readings">("f").to_expr().cast(Type::text) },
        { "quality", Frame::column<"quality">("f").to_expr().cast(Type::text) },
        { "raw_packets", Frame::column<"raw_packets">("f").to_expr().cast(Type::text) },
        Frame::column<"packet_id">("f").select(),
        { "raw_payloads", Frame::column<"raw_payloads">("f").to_expr().cast(Type::text) },
    });
    applyRecordWindow(query, range, direction, limit, cursor);
    return query;
}

// 开放接口不输出原始报文，在列式压缩分块上跳过全部报文列的读取与解压。
ruvia::db_query selectPointRecordsQuery(
    const ParsedRange& range,
    ruvia::order_direction direction,
    std::int64_t limit,
    const std::optional<HistoryCursor>& cursor
) {
    ruvia::db_query query;
    query.select({
        { "id", Frame::column<"id">("f").to_expr() },
        { "report_time", Frame::column<"report_time">("f").to_expr() },
        Frame::column<"received_at">("f").select(),
        { "layout_id", Frame::column<"layout_id">("f").to_expr().cast(Type::text) },
        { "readings", Frame::column<"readings">("f").to_expr().cast(Type::text) },
        { "quality", Frame::column<"quality">("f").to_expr().cast(Type::text) },
    });
    applyRecordWindow(query, range, direction, limit, cursor);
    return query;
}

// 共享原文只对整包设备均可见的管理端用户开放；按本批实际出现的去重 packet_id 批量校验一次。
ruvia::db_query sharedPacketsQuery(const DeviceActor& reader, std::span<const ruvia::uuid> packetIds) {
    const auto devices = Packet::column<"device_ids">("packet").to_expr();
    const auto deviceId = Expr::table_column("member", "id").cast(Type::uuid);
    const std::array<ruvia::pg_source_column, 1> columns{ { { .name_ = "id" } } };
    ruvia::pg_query denied;
    denied.select(deviceId)
        .from_function(Expr::call("jsonb_array_elements_text", { devices }), "member", { .columns_ = columns })
        .where(!Expr::binary(deviceId, ruvia::db_binary_operator::in, Expr::subquery(DeviceScopeQuery::visibleIds(reader))).is_true());
    ruvia::db_query shared;
    shared.select({ Packet::column<"id">("packet").select(), Packet::column<"payload">("packet").select() })
        .from(Packet::table_name(), "packet")
        .where(Packet::column<"id">("packet").in(packetIds))
        .and_where(Expr::call("jsonb_array_length", { devices }) > 0)
        .and_where(!ruvia::db_predicate::exists(denied.query()));
    return shared;
}

template <typename Executor>
ruvia::task<void> loadSharedPackets(Executor& executor, const DeviceActor& reader, const FrameRows& rows, SharedPackets& cache) {
    std::vector<ruvia::uuid> missing;
    for (const auto& row : rows) {
        if (!row.has_value<"packet_id">()) {
            continue;
        }
        if (row.has_value<"raw_packets">() && row.get<"raw_packets">() != "{}") {
            continue;
        }
        const auto& packetId = row.get<"packet_id">();
        const auto [it, inserted] = cache.try_emplace(packetId, std::nullopt);
        if (inserted) {
            missing.push_back(packetId);
        }
    }
    if (missing.empty()) {
        co_return;
    }
    for (std::size_t offset = 0; offset < missing.size(); offset += kSharedPacketBatchSize) {
        const auto count = (std::min)(kSharedPacketBatchSize, missing.size() - offset);
        const std::span<const ruvia::uuid> batch(missing.data() + offset, count);
        const auto query = sharedPacketsQuery(reader, batch);
        const ruvia::db_rows rawRows = co_await executor.query(query);
        const auto fetched = ruvia::decode_db_rows<entities::SharedHistoryPacketRow>(rawRows);
        for (const entities::SharedHistoryPacketRow& packet : fetched) {
            std::string hexJson;
            hexJson.reserve(packet.get<"payload">().size() * 2 + 4);
            hexJson.append("[\"");
            ruvia::append_upper_hex(hexJson, packet.get<"payload">().view());
            hexJson.append("\"]");
            cache[packet.get<"id">()] = std::move(hexJson);
        }
    }
}

// 布局按内容寻址，优先复用 Worker 本地缓存，未命中时再读库。
template <typename Rows>
ruvia::task<void> loadLayouts(ruvia::db_executor database, ruvia::context* workerContext, const Rows& rows, Layouts& known) {
    std::vector<std::string_view> missing;
    for (const auto& row : rows) {
        const auto [it, inserted] = known.try_emplace(row.template get<"layout_id">());
        if (inserted) {
            missing.push_back(it->first);
        }
    }
    if (missing.empty()) {
        co_return;
    }
    if (workerContext) {
        const auto& port = workerContext->worker_state<service::common::TelemetryPort>();
        if (port.loadLayouts) {
            auto cached = co_await port.loadLayouts(*workerContext, missing);
            if (cached.size() != missing.size()) {
                throw std::runtime_error("telemetry layout is missing");
            }
            for (auto& layout : cached) {
                known.at(layout->id) = std::move(layout);
            }
            co_return;
        }
    }
    auto layouts = co_await DeviceHistoryService::layouts(database, missing);
    if (layouts.size() != missing.size()) {
        throw std::runtime_error("telemetry layout is missing");
    }
    for (auto& layout : layouts) {
        known.at(layout.id) = std::make_shared<const FrameLayout>(std::move(layout));
    }
}

std::int64_t roundedMilliseconds(ruvia::utc_microseconds time) noexcept {
    // 保持原 SQL round(epoch * 1000) 的半毫秒远离零舍入。
    const auto us = time.time_since_epoch().count();
    return us / 1000 + (us % 1000 >= 500) - (us % 1000 <= -500);
}

void appendResolvedRawPayloadsJson(
    std::string& out,
    const entities::HistoryFrameRow& row,
    const FrameLayout& layout,
    const DeviceActor& reader,
    const SharedPackets& sharedPackets
) {
    if (row.has_value<"raw_packets">() && appendRawPacketsHexJson(out, row.get<"raw_packets">())) {
        return;
    }
    if (row.has_value<"packet_id">()) {
        const auto found = sharedPackets.find(row.get<"packet_id">());
        if (found != sharedPackets.end() && found->second) {
            out.append(*found->second);
            return;
        }
    }
    if (row.has_value<"raw_payloads">() && (reader.superadmin || layout.protocol != "MQTT")) {
        std::string_view raw = row.get<"raw_payloads">();
        ruvia::skip_json_whitespace(raw);
        const auto start = raw;
        if (!ruvia::skip_json_value(raw, 0)) {
            throw std::runtime_error("telemetry frame raw_payloads JSON is invalid");
        }
        const auto trimmed = start.substr(0, start.size() - raw.size());
        ruvia::skip_json_whitespace(raw);
        if (!raw.empty()) {
            throw std::runtime_error("telemetry frame raw_payloads JSON is invalid");
        }
        out.append(trimmed);
        return;
    }
    out.append("[]");
}

std::string resolveRawPayloadsText(
    const entities::HistoryFrameRow& row,
    const FrameLayout& layout,
    const DeviceActor& reader,
    const SharedPackets& sharedPackets
) {
    std::string out;
    appendResolvedRawPayloadsJson(out, row, layout, reader, sharedPackets);
    return out;
}

template <typename Row>
std::shared_ptr<message::telemetry::Frame> restoreFrame(std::string_view deviceId, const Row& row, const Layouts& known) {
    auto frame = std::make_shared<message::telemetry::Frame>();
    frame->deviceId = deviceId;
    frame->id = row.template get<"id">().to_string();
    frame->at = roundedMilliseconds(row.template get<"report_time">());
    frame->receivedAt = roundedMilliseconds(row.template get<"received_at">());
    frame->layout = known.at(row.template get<"layout_id">());
    frame->reserve(frame->layout->points.size());
    frame->restore(
        row.template get<"readings">(),
        row.template has_value<"quality">() ? std::string_view(row.template get<"quality">()) : std::string_view{}
    );
    return frame;
}

[[nodiscard]] std::string_view tokenValueType(bool isMedia, std::string_view token) noexcept {
    if (isMedia) {
        return "media";
    }
    switch (token.front()) {
        case '"':
            return "string";
        case 't':
        case 'f':
            return "boolean";
        case 'n':
            return "null";
        case '{':
        case '[':
            return "json";
        default:
            return "number";
    }
}

struct CompiledHistoryPoint final {
    std::uint32_t ordinal{};
    bool isMedia{};
    std::string beforeValue;
    std::string afterValueBeforeType;
};

struct CompiledHistoryLayout final {
    const FrameLayout* layout{};
    std::size_t totalOrdinals{};
    std::string afterIdBeforeReportTime;
    std::string afterReportTimeBeforeValues;
    std::vector<CompiledHistoryPoint> points;
};

CompiledHistoryLayout compileHistoryLayout(const FrameLayout& layout) {
    CompiledHistoryLayout compiled;
    compiled.layout = &layout;
    compiled.totalOrdinals = layout.points.size();

    compiled.afterIdBeforeReportTime.append("\",\"protocol\":");
    ruvia::append_json_string(compiled.afterIdBeforeReportTime, layout.protocol);
    compiled.afterIdBeforeReportTime.append(",\"reportTime\":\"");

    compiled.afterReportTimeBeforeValues.append("\",\"source\":");
    ruvia::append_json_string(compiled.afterReportTimeBeforeValues, layout.source);
    compiled.afterReportTimeBeforeValues.append(",\"functionCode\":");
    if (layout.functionCode.empty()) {
        compiled.afterReportTimeBeforeValues.append("null");
    } else {
        ruvia::append_json_string(compiled.afterReportTimeBeforeValues, layout.functionCode);
    }
    compiled.afterReportTimeBeforeValues.append(",\"values\":{");

    // 保持与 model_map::insert_or_assign 一致的首次插入键顺序与末次点位覆盖语义。
    struct UniquePointSlot final {
        std::string_view id;
        std::uint32_t ordinal{};
    };

    std::vector<UniquePointSlot> uniqueSlots;
    uniqueSlots.reserve(layout.points.size());
    for (std::uint32_t ordinal = 0; ordinal < layout.points.size(); ++ordinal) {
        const auto id = layout.points[ordinal].get<"id">().view();
        auto found = std::ranges::find(uniqueSlots, id, &UniquePointSlot::id);
        if (found == uniqueSlots.end()) {
            uniqueSlots.push_back({ .id = id, .ordinal = ordinal });
        } else {
            found->ordinal = ordinal;
        }
    }

    compiled.points.reserve(uniqueSlots.size());
    for (std::size_t idx = 0; idx < uniqueSlots.size(); ++idx) {
        const auto ordinal = uniqueSlots[idx].ordinal;
        const auto& attributes = layout.points[ordinal];
        CompiledHistoryPoint point;
        point.ordinal = ordinal;
        point.isMedia = message::telemetry::isMedia(attributes);

        if (idx > 0) {
            point.beforeValue.push_back(',');
        }
        ruvia::append_json_string(point.beforeValue, attributes.get<"id">().view());
        point.beforeValue.append(":{\"value\":");

        point.afterValueBeforeType.append(",\"name\":");
        ruvia::append_json_string(point.afterValueBeforeType, attributes.get<"name">().view());
        point.afterValueBeforeType.append(",\"unit\":");
        ruvia::append_json_string(point.afterValueBeforeType, attributes.get<"unit">().view());
        point.afterValueBeforeType.append(",\"value_type\":\"");

        compiled.points.push_back(std::move(point));
    }
    return compiled;
}

// 预编译布局静态 JSON 片段，整批历史行直写单一响应缓冲区，避免逐行逐点构造中间对象树。
class HistoryJsonWriter final {
  public:
    void begin(std::size_t expectedRecords = 0) {
        if (expectedRecords > 0) {
            out_.reserve(128 + expectedRecords * 384);
        } else {
            out_.reserve(128);
        }
        out_.append("{\"code\":0,\"message\":\"ok\",\"data\":{\"list\":[");
    }

    [[nodiscard]] std::size_t size() const noexcept { return count_; }

    void appendRow(
        const entities::HistoryFrameRow& row,
        const Layouts& known,
        const DeviceActor& reader,
        const SharedPackets& sharedPackets
    ) {
        const auto& compiled = resolveCompiled(row.get<"layout_id">(), known);
        if (count_++ > 0) {
            out_.push_back(',');
        }

        std::array<char, ruvia::uuid::text_size> idBuffer{};
        out_.append("{\"id\":\"");
        out_.append(row.get<"id">().format_to(idBuffer));
        out_.append(compiled.afterIdBeforeReportTime);

        const auto reportTime = row.get<"report_time">();
        const auto precision = std::chrono::floor<std::chrono::seconds>(reportTime) == reportTime
            ? ruvia::rfc3339_subsecond_precision::seconds
            : ruvia::rfc3339_subsecond_precision::microseconds;
        std::array<char, ruvia::rfc3339_utc_max_size> timeBuffer{};
        out_.append(ruvia::format_rfc3339_utc_to(reportTime, timeBuffer, precision).value());
        out_.append(compiled.afterReportTimeBeforeValues);

        tokens_.resize(compiled.totalOrdinals);
        std::string_view remaining = row.get<"readings">();
        std::size_t scanned = 0;
        const bool isArray = ruvia::consume_json_array_elements(remaining, 0, [&](std::string_view& element) {
            ruvia::skip_json_whitespace(element);
            const auto start = element;
            if (!ruvia::skip_json_value(element, 1)) {
                return false;
            }
            if (scanned >= compiled.totalOrdinals) {
                return false;
            }
            tokens_[scanned++] = start.substr(0, start.size() - element.size());
            return true;
        });
        ruvia::skip_json_whitespace(remaining);
        if (!isArray || !remaining.empty() || scanned != compiled.totalOrdinals) {
            throw std::runtime_error("telemetry frame does not match its layout");
        }

        qualityOverrides_.clear();
        if (row.has_value<"quality">() && !row.get<"quality">().empty()) {
            const auto exceptions = ruvia::parse_json<message::telemetry::QualityMap>(row.get<"quality">()).value();
            qualityOverrides_.reserve(exceptions.size());
            for (const auto& [ordinalText, qualityValue] : exceptions) {
                qualityOverrides_.emplace_back(
                    ruvia::parse_integer<std::uint32_t>(ordinalText.view()).value(),
                    std::string(qualityValue.view())
                );
            }
        }

        for (const auto& point : compiled.points) {
            const auto token = tokens_[point.ordinal];
            out_.append(point.beforeValue);
            out_.append(message::telemetry::historicalValue(token));
            out_.append(point.afterValueBeforeType);
            out_.append(tokenValueType(point.isMedia, token));
            out_.append("\",\"quality\":");
            bool wroteOverride = false;
            if (!qualityOverrides_.empty()) {
                const auto found = std::ranges::find(qualityOverrides_, point.ordinal, &std::pair<std::uint32_t, std::string>::first);
                if (found != qualityOverrides_.end()) {
                    ruvia::append_json_string(out_, found->second);
                    out_.push_back('}');
                    wroteOverride = true;
                }
            }
            if (!wroteOverride) {
                out_.append(token == "null" ? "\"missing\"}" : "\"good\"}");
            }
        }

        out_.append("},\"rawPayloadHex\":");
        appendResolvedRawPayloadsJson(out_, row, *compiled.layout, reader, sharedPackets);
        out_.push_back('}');
    }

    [[nodiscard]] std::string finish(
        std::int64_t total,
        std::int64_t page,
        std::int64_t pageSize,
        std::int64_t totalPages
    ) && {
        out_.append("],\"total\":");
        ruvia::append_decimal(out_, total);
        out_.append(",\"page\":");
        ruvia::append_decimal(out_, page);
        out_.append(",\"pageSize\":");
        ruvia::append_decimal(out_, pageSize);
        out_.append(",\"totalPages\":");
        ruvia::append_decimal(out_, totalPages);
        out_.append("}}");
        return std::move(out_);
    }

  private:
    const CompiledHistoryLayout& resolveCompiled(std::string_view layoutId, const Layouts& known) {
        if (lastCompiled_ && layoutId == lastLayoutId_) {
            return *lastCompiled_;
        }
        auto it = compiledLayouts_.find(layoutId);
        if (it == compiledLayouts_.end()) {
            const auto& layout = *known.at(std::string(layoutId));
            it = compiledLayouts_.emplace(layout.id, compileHistoryLayout(layout)).first;
        }
        lastLayoutId_ = it->first;
        lastCompiled_ = &it->second;
        return *lastCompiled_;
    }

    std::string out_;
    std::size_t count_{};
    std::map<std::string, CompiledHistoryLayout, std::less<>> compiledLayouts_;
    std::string_view lastLayoutId_;
    const CompiledHistoryLayout* lastCompiled_{};
    std::vector<std::string_view> tokens_;
    std::vector<std::pair<std::uint32_t, std::string>> qualityOverrides_;
};

struct MatchedHistoryChunk final {
    ruvia::utc_microseconds rangeStart;
    ruvia::utc_microseconds rangeEnd;
    std::int64_t count{};
};

std::optional<std::vector<MatchedHistoryChunk>> tryMatchNonOverlappingChunks(
    const ruvia::entity_rows<entities::HistoryChunkCountRow>& counts,
    const ruvia::entity_rows<entities::HistoryChunkRangeRow>& ranges,
    std::int64_t expectedTotal
) {
    std::unordered_map<std::int64_t, std::pair<ruvia::utc_microseconds, ruvia::utc_microseconds>> rangeByOid;
    rangeByOid.reserve(ranges.size());
    for (const auto& chunk : ranges) {
        rangeByOid.emplace(chunk.get<"oid">(), std::pair{ chunk.get<"range_start">(), chunk.get<"range_end">() });
    }

    std::vector<MatchedHistoryChunk> chunks;
    chunks.reserve(counts.size());
    std::int64_t matchedSum = 0;
    for (const auto& row : counts) {
        const auto cnt = row.get<"cnt">();
        if (cnt <= 0) {
            continue;
        }
        const auto found = rangeByOid.find(row.get<"oid">());
        if (found == rangeByOid.end() || found->second.first >= found->second.second) {
            return std::nullopt;
        }
        matchedSum += cnt;
        chunks.push_back({ .rangeStart = found->second.first, .rangeEnd = found->second.second, .count = cnt });
    }
    if (matchedSum != expectedTotal || chunks.empty()) {
        return std::nullopt;
    }

    std::ranges::sort(chunks, std::ranges::greater{}, &MatchedHistoryChunk::rangeStart);
    for (std::size_t i = 1; i < chunks.size(); ++i) {
        if (chunks[i].rangeEnd > chunks[i - 1].rangeStart) {
            return std::nullopt;
        }
    }
    return chunks;
}

template <typename RowType, typename QueryFactory>
ruvia::task<void> appendOlderDescRows(
    ruvia::db_transaction& tx,
    const ParsedRange& fullRange,
    ruvia::utc_microseconds probeStart,
    std::int64_t remainingLimit,
    QueryFactory& makeSelectQuery,
    ruvia::entity_rows<RowType>& rows
) {
    ParsedRange olderRange = fullRange;
    olderRange.end = probeStart;
    olderRange.endExclusive = true;
    const auto olderSql = makeSelectQuery(olderRange, ruvia::order_direction::desc, remainingLimit, std::nullopt);
    auto olderRows = ruvia::decode_db_rows<RowType>(co_await tx.query(olderSql));
    if (rows.empty()) {
        rows = std::move(olderRows);
    } else if (!olderRows.empty()) {
        rows.reserve(rows.size() + olderRows.size());
        for (auto& older : olderRows) {
            rows.push_back(std::move(older));
        }
    }
}

template <typename RowType, typename QueryFactory>
struct PageQueryOutcome final {
    std::int64_t total{};
    bool cursorMissing{};
    bool reverseOrder{};
    ruvia::entity_rows<RowType> rows;
    SharedPackets sharedPackets;
};

template <typename RowType, typename QueryFactory>
ruvia::task<PageQueryOutcome<RowType, QueryFactory>> executePagedQuery(
    ruvia::db_executor database,
    const ParsedRange& range,
    service::common::Page pagination,
    const std::optional<HistoryCursor>& cursor,
    const DeviceActor* reader,
    QueryFactory makeSelectQuery
) {
    PageQueryOutcome<RowType, QueryFactory> outcome;
    if (range.knownEmpty()) {
        outcome.cursorMissing = cursor.has_value();
        co_return outcome;
    }

    outcome = co_await database.in_transaction(
        [&](ruvia::db_transaction& tx) -> ruvia::task<PageQueryOutcome<RowType, QueryFactory>> {
            PageQueryOutcome<RowType, QueryFactory> state;
            // 首页和游标续页合并到同一趟流水线；跨长周期时先只取近期窗口，不足一页再同快照补齐旧记录。
            if (cursor || pagination.offset == 0) {
                const auto probeRange = makeDescProbeRange(range, cursor);
                const auto countSql = pageCount(range, cursor);
                const auto recordsSql = makeSelectQuery(
                    probeRange ? *probeRange : range,
                    ruvia::order_direction::desc,
                    pagination.pageSize,
                    cursor
                );
                auto pipeline = tx.pipeline();
                configureHistorySession(pipeline);
                pipeline.query(countSql);
                pipeline.query(recordsSql);
                auto results = co_await pipeline.flush();
                const ruvia::db_rows countRows = std::move(results[results.size() - 2]).take_rows();
                if (countRows.empty()) {
                    state.cursorMissing = cursor.has_value();
                    co_return state;
                }
                state.total = countRows.front()[0].template as<std::int64_t>().value();
                if (state.total == 0) {
                    co_return state;
                }
                state.rows = ruvia::decode_db_rows<RowType>(std::move(results.back()).take_rows());
                const auto expectedRows = cursor ? pagination.pageSize : (std::min)(pagination.pageSize, state.total);
                if (probeRange && static_cast<std::int64_t>(state.rows.size()) < expectedRows) {
                    co_await appendOlderDescRows(
                        tx,
                        range,
                        *probeRange->start,
                        pagination.pageSize - static_cast<std::int64_t>(state.rows.size()),
                        makeSelectQuery,
                        state.rows
                    );
                }
                if constexpr (std::is_same_v<RowType, entities::HistoryFrameRow>) {
                    if (reader && !state.rows.empty()) {
                        co_await loadSharedPackets(tx, *reader, state.rows, state.sharedPackets);
                    }
                }
                co_return state;
            }

            bool chunkResolved = false;
            auto direction = ruvia::order_direction::desc;
            std::optional<HistoryCursor> after;
            ParsedRange fetchRange = range;
            std::int64_t limit = pagination.pageSize;

            // 深跳页在首趟直接按分块统计行数：既一次求得总数，又免去对全部分块的二次扫描。
            if (pagination.offset >= kChunkSeekSkipThreshold && range.canChunkSeek()) {
                auto pipeline = tx.pipeline();
                configureHistorySession(pipeline);
                pipeline.query(chunkCountsQuery(range));
                pipeline.query(entities::kHistoryChunkRangesSql);
                auto results = co_await pipeline.flush();
                const ruvia::entity_rows<entities::HistoryChunkCountRow> counts =
                    ruvia::decode_db_rows<entities::HistoryChunkCountRow>(std::move(results[results.size() - 2]).take_rows());
                const ruvia::entity_rows<entities::HistoryChunkRangeRow> ranges =
                    ruvia::decode_db_rows<entities::HistoryChunkRangeRow>(std::move(results.back()).take_rows());
                for (const entities::HistoryChunkCountRow& row : counts) {
                    if (row.get<"cnt">() > 0) {
                        state.total += row.get<"cnt">();
                    }
                }
                if (pagination.offset >= state.total) {
                    co_return state;
                }
                const auto remaining = state.total - pagination.offset;
                limit = (std::min)(pagination.pageSize, remaining);
                if (const auto chunks = tryMatchNonOverlappingChunks(counts, ranges, state.total)) {
                    std::int64_t offsetInFirst = pagination.offset;
                    std::size_t firstChunk = 0;
                    while (firstChunk < chunks->size() && offsetInFirst >= (*chunks)[firstChunk].count) {
                        offsetInFirst -= (*chunks)[firstChunk].count;
                        ++firstChunk;
                    }
                    if (firstChunk < chunks->size()) {
                        std::int64_t available = (*chunks)[firstChunk].count - offsetInFirst;
                        std::size_t lastChunk = firstChunk;
                        while (available < limit && lastChunk + 1 < chunks->size()) {
                            ++lastChunk;
                            available += (*chunks)[lastChunk].count;
                        }

                        const auto& target = (*chunks)[firstChunk];
                        ParsedRange targetChunkRange = range;
                        targetChunkRange.start = (std::max)(*range.start, target.rangeStart);
                        if (*range.end < target.rangeEnd) {
                            targetChunkRange.end = *range.end;
                            targetChunkRange.endExclusive = false;
                        } else {
                            targetChunkRange.end = target.rangeEnd;
                            targetChunkRange.endExclusive = true;
                        }

                        if (offsetInFirst == 0) {
                            fetchRange = targetChunkRange;
                            fetchRange.start = (std::max)(*range.start, (*chunks)[lastChunk].rangeStart);
                            direction = ruvia::order_direction::desc;
                            chunkResolved = true;
                        } else {
                            const auto anchorIndex = offsetInFirst - 1;
                            const auto descOffset = anchorIndex;
                            const auto ascOffset = target.count - 1 - anchorIndex;
                            const auto seekDir = descOffset <= ascOffset ? ruvia::order_direction::desc : ruvia::order_direction::asc;
                            const auto seekSkip = (std::min)(descOffset, ascOffset) + 1;
                            const ruvia::db_rows anchorRows = co_await tx.query(pageAnchor(targetChunkRange, seekDir, seekSkip));
                            if (!anchorRows.empty()) {
                                after = HistoryCursor{
                                    anchorRows.front()[0].template as<ruvia::utc_microseconds>().value(),
                                    anchorRows.front()[1].template as<ruvia::uuid>().value(),
                                };
                                fetchRange = range;
                                fetchRange.start = (std::max)(*range.start, (*chunks)[lastChunk].rangeStart);
                                fetchRange.end = after->reportTime;
                                fetchRange.endExclusive = false;
                                direction = ruvia::order_direction::desc;
                                chunkResolved = true;
                            }
                        }
                    }
                }
            } else {
                const ruvia::db_rows countRows = co_await startHistoryRead(tx, pageCount(range, std::nullopt));
                if (countRows.empty()) {
                    co_return state;
                }
                state.total = countRows.front()[0].template as<std::int64_t>().value();
                if (pagination.offset >= state.total) {
                    co_return state;
                }
                limit = (std::min)(pagination.pageSize, state.total - pagination.offset);
            }

            if (!chunkResolved) {
                const auto remaining = state.total - pagination.offset;
                const auto tail = remaining - limit;
                direction = tail < pagination.offset ? ruvia::order_direction::asc : ruvia::order_direction::desc;
                const auto skip = (std::min)(pagination.offset, tail);
                if (skip > 0) {
                    const ruvia::db_rows anchor = co_await tx.query(pageAnchor(range, direction, skip));
                    after = HistoryCursor{
                        anchor.front()[0].template as<ruvia::utc_microseconds>().value(),
                        anchor.front()[1].template as<ruvia::uuid>().value(),
                    };
                }
            }

            state.reverseOrder = (direction == ruvia::order_direction::asc);
            if (!chunkResolved && direction == ruvia::order_direction::desc) {
                const auto probeRange = makeDescProbeRange(fetchRange, after);
                const auto recordsSql = makeSelectQuery(probeRange ? *probeRange : fetchRange, direction, limit, after);
                state.rows = ruvia::decode_db_rows<RowType>(co_await tx.query(recordsSql));
                if (probeRange && static_cast<std::int64_t>(state.rows.size()) < limit) {
                    co_await appendOlderDescRows(
                        tx,
                        fetchRange,
                        *probeRange->start,
                        limit - static_cast<std::int64_t>(state.rows.size()),
                        makeSelectQuery,
                        state.rows
                    );
                }
            } else {
                const auto recordsSql = makeSelectQuery(fetchRange, direction, limit, after);
                state.rows = ruvia::decode_db_rows<RowType>(co_await tx.query(recordsSql));
            }
            if constexpr (std::is_same_v<RowType, entities::HistoryFrameRow>) {
                if (reader && !state.rows.empty()) {
                    co_await loadSharedPackets(tx, *reader, state.rows, state.sharedPackets);
                }
            }
            co_return state;
        },
        ruvia::db_transaction_options{
            .isolation_ = ruvia::db_transaction_isolation::repeatable_read,
            .access_mode_ = ruvia::db_transaction_access_mode::read_only,
        }
    );
    co_return outcome;
}

ruvia::task<service::common::Result<std::string>> readPage(
    ruvia::db_executor database,
    ruvia::context& workerContext,
    HistoryRange range,
    const DeviceHistoryQuery& body,
    const DeviceActor& reader
) {
    const auto page = service::common::tryNormalizePage(*body.get<"page">(), *body.get<"pageSize">());
    if (!page) {
        co_return service::common::err(page.error());
    }
    std::optional<HistoryCursor> cursor;
    if (const auto& time = body.get<"cursorReportTime">()) {
        cursor = HistoryCursor{ ruvia::parse_rfc3339_utc(time->view()).value(), ruvia::uuid{ body.get<"cursorId">()->view() } };
    }

    const auto parsedRange = parseRange(range);
    auto outcome = co_await executePagedQuery<entities::HistoryFrameRow>(
        database,
        parsedRange,
        *page,
        cursor,
        &reader,
        &selectAdminRecordsQuery
    );
    if (outcome.cursorMissing || (cursor && outcome.total == 0)) {
        co_return service::common::err(18002, "历史游标已失效，请按页码重新查询", 400);
    }

    Layouts known;
    co_await loadLayouts(database, &workerContext, outcome.rows, known);

    HistoryJsonWriter writer;
    writer.begin(outcome.rows.size());
    if (outcome.reverseOrder) {
        for (std::size_t i = outcome.rows.size(); i > 0; --i) {
            writer.appendRow(outcome.rows[i - 1], known, reader, outcome.sharedPackets);
        }
    } else {
        for (const auto& row : outcome.rows) {
            writer.appendRow(row, known, reader, outcome.sharedPackets);
        }
    }
    const auto totalPages = (outcome.total + page->pageSize - 1) / page->pageSize;
    co_return std::move(writer).finish(outcome.total, page->page, page->pageSize, totalPages);
}

// 不分页时整个范围即唯一一页，按时间升序返回。先限量计数，超限时不读取点值。
ruvia::task<service::common::Result<std::string>> readRange(
    ruvia::db_executor database,
    ruvia::context& workerContext,
    HistoryRange range,
    const DeviceActor& reader
) {
    const auto parsedRange = parseRange(range);
    if (parsedRange.knownEmpty()) {
        HistoryJsonWriter empty;
        empty.begin();
        co_return std::move(empty).finish(0, 1, 0, 0);
    }

    // 每段独立借用连接，序列化点值和加载布局时不占用历史查询的事务槽位。
    const auto read = [&database](const ruvia::db_query& query) {
        return database.in_transaction(
            [&query](ruvia::db_transaction& tx) {
                return startHistoryRead(tx, query);
            },
            ruvia::db_transaction_options{ .access_mode_ = ruvia::db_transaction_access_mode::read_only }
        );
    };

    const auto counted = rangeBoundedCount(parsedRange);
    const auto counts = co_await read(counted);
    const auto total = counts.front()[0].as<std::int64_t>().value();
    const auto tooMany = [] {
        return service::common::err(18002, "所选时间范围内历史记录超过 " + std::to_string(kHistoryRangeRecordLimit) + " 条，请缩小时间范围", 400);
    };
    if (total > kHistoryRangeRecordLimit) {
        co_return tooMany();
    }

    HistoryJsonWriter writer;
    writer.begin(static_cast<std::size_t>(total));
    Layouts known;
    SharedPackets sharedPackets;
    std::optional<HistoryCursor> cursor;
    while (total > 0) {
        // 预计最后一段多取一条，避免整段结束时再发空查询，也检测计数后的补传。
        const auto limit = total - static_cast<std::int64_t>(writer.size()) <= kRangeChunk ? kRangeChunk + 1 : kRangeChunk;
        const auto query = selectAdminRecordsQuery(parsedRange, ruvia::order_direction::asc, limit, cursor);
        auto rows = ruvia::decode_db_rows<entities::HistoryFrameRow>(co_await read(query));
        if (writer.size() + rows.size() > static_cast<std::size_t>(kHistoryRangeRecordLimit)) {
            co_return tooMany();
        }
        if (!rows.empty()) {
            co_await loadLayouts(database, &workerContext, rows, known);
            co_await loadSharedPackets(database, reader, rows, sharedPackets);
            for (const auto& row : rows) {
                writer.appendRow(row, known, reader, sharedPackets);
            }
        }
        if (rows.size() < static_cast<std::size_t>(limit)) {
            break;
        }
        cursor = HistoryCursor{ rows.back().get<"report_time">(), rows.back().get<"id">() };
    }
    const auto count = static_cast<std::int64_t>(writer.size());
    co_return std::move(writer).finish(count, 1, count, (std::min)(count, std::int64_t{ 1 }));
}

} // namespace

ruvia::task<service::common::Result<HistoryPage>> DeviceHistoryService::page(
    ruvia::db_executor database,
    HistoryRange range,
    service::common::Page pagination,
    const DeviceActor* reader,
    std::optional<HistoryCursor> cursor,
    ruvia::context* workerContext
) {
    const auto parsedRange = parseRange(range);
    HistoryPage result;

    if (reader) {
        auto outcome = co_await executePagedQuery<entities::HistoryFrameRow>(
            database,
            parsedRange,
            pagination,
            cursor,
            reader,
            &selectAdminRecordsQuery
        );
        if (outcome.cursorMissing || (cursor && outcome.total == 0)) {
            co_return service::common::err(18002, "历史游标已失效，请按页码重新查询", 400);
        }
        result.total = outcome.total;
        Layouts known;
        co_await loadLayouts(database, workerContext, outcome.rows, known);
        result.records.reserve(outcome.rows.size());
        const auto build = [&](const entities::HistoryFrameRow& row) {
            auto frame = restoreFrame(range.deviceId, row, known);
            auto rawPayloads = resolveRawPayloadsText(row, *frame->layout, *reader, outcome.sharedPackets);
            return HistoryRecord{ .frame = std::move(frame), .reportTime = row.get<"report_time">(), .rawPayloads = std::move(rawPayloads) };
        };
        if (outcome.reverseOrder) {
            for (std::size_t i = outcome.rows.size(); i > 0; --i) {
                result.records.push_back(build(outcome.rows[i - 1]));
            }
        } else {
            for (const auto& row : outcome.rows) {
                result.records.push_back(build(row));
            }
        }
        co_return result;
    }

    auto outcome = co_await executePagedQuery<entities::HistoryPointFrameRow>(
        database,
        parsedRange,
        pagination,
        cursor,
        nullptr,
        &selectPointRecordsQuery
    );
    if (outcome.cursorMissing || (cursor && outcome.total == 0)) {
        co_return service::common::err(18002, "历史游标已失效，请按页码重新查询", 400);
    }
    result.total = outcome.total;
    Layouts known;
    co_await loadLayouts(database, workerContext, outcome.rows, known);
    result.records.reserve(outcome.rows.size());
    const auto build = [&](const entities::HistoryPointFrameRow& row) {
        return HistoryRecord{
            .frame = restoreFrame(range.deviceId, row, known),
            .reportTime = row.get<"report_time">(),
            .rawPayloads = "[]",
        };
    };
    if (outcome.reverseOrder) {
        for (std::size_t i = outcome.rows.size(); i > 0; --i) {
            result.records.push_back(build(outcome.rows[i - 1]));
        }
    } else {
        for (const auto& row : outcome.rows) {
            result.records.push_back(build(row));
        }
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

ruvia::task<service::common::Result<std::string>> DeviceHistoryService::list(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body) {
    if (auto access = co_await DeviceAccessService::require(c, id, DeviceAccessLevel::view); !access) {
        co_return service::common::err(std::move(access.error()));
    }
    const auto reader = co_await DeviceAccessService::actor(c);
    if (!reader) {
        co_return service::common::err(reader.error());
    }
    const HistoryRange range{ id, body.get<"startTime">().view(), body.get<"endTime">().view() };
    try {
        co_return co_await (body.get<"page">() ? readPage(db(c), c.connection(), range, body, *reader) : readRange(db(c), c.connection(), range, *reader));
    } catch (const ruvia::db_error& error) {
        const auto state = error.sqlstate();
        if (state == "22007" || state == "22008" || state == "22009") {
            co_return service::common::err(18002, "时间范围格式错误", 400);
        }
        throw;
    }
}

} // namespace service::device
