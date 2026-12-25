#include "service/features/telemetry/state/state.processor.h"

#include <algorithm>
#include <array>
#include <limits>
#include <utility>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/json_codec.h>

#include "service/entities/device.entity.h"
#include "service/entities/sync.entity.h"
#include "service/entities/telemetry.entity.h"
#include "service/features/telemetry/state/state.entity.h"

namespace service::telemetry {
namespace {

using Device = service::entities::DeviceEntity;
using State = service::entities::TelemetryStateEntity;
using History = service::entities::TelemetryFrameEntity;
using Expr = ruvia::db_expr;
using Type = ruvia::db_data_type;
using SourceFrames = ruvia::model_array<persistence::SourceFrame>;

RUVIA_MODEL(TailStart, RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(at, std::int64_t), RUVIA_OPTIONAL_FIELD(received, std::int64_t));

// 覆盖 MQTT 和 Edge 单会话在途窗口。不同采集源可生成尾部相同的 UUID。
constexpr std::size_t kRecentIds = 256;

std::string_view stream(const FrameLayout& layout) {
    return layout.source == "derived" ? std::string_view("derived") : layout.modelId.empty() ? std::string_view("device")
                                                                                             : std::string_view(layout.modelId);
}

void selectSnapshots(ruvia::db_query_builder<Device>& query, std::span<const std::string_view> ids, Restore mode) {
    const auto ownerField = [mode](const auto& column) {
        return (mode == Restore::View ? Expr::null() : column.to_expr()).cast(Type::text);
    };
    const auto received = ruvia::pg_expr::json_get_text(State::column<"recent">("s").to_expr(), "received").cast(Type::big_int);
    query.select({ Device::column<"id">("d").coalesce_text("", "device_id"), Device::column<"link_id">("d").coalesce_text(), { "latest", State::column<"latest">("s").to_expr().cast(Type::text) }, { "anchors", ownerField(State::column<"anchors">("s")) }, { "recent", ownerField(State::column<"recent">("s")) }, State::column<"last_report_at_ms">("s").select(), { "received", received }, State::column<"online_until_ms">("s").select(), { "derived", ownerField(State::column<"derived">("s")) } })
        .join<State>(ruvia::db_join_type::left, "s", State::column<"device_id">("s") == Device::column<"id">("d"))
        .where(Device::column<"id">("d").in(ids))
        .and_where(Device::column<"deleted_at">("d").is_null());
}

Expr milliseconds(const Expr& timestamp) {
    return Expr::call("round", { ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, timestamp) * 1000 }).cast(Type::big_int);
}

// 仅归属方冷启动和提交失败后执行。按主键从窗口下界读取标识，不解码历史点值。
void selectReplayIds(ruvia::db_query_builder<State>& query, std::span<const std::string_view> ids) {
    const auto window = State::column<"recent">("s").to_expr();
    const auto start = persistence::timestamp(ruvia::pg_expr::json_get_text(window, "at").cast(Type::big_int));
    const auto after = persistence::timestamp(ruvia::pg_expr::json_get_text(window, "after").cast(Type::big_int));
    const auto device = State::column<"device_id">("s").to_expr();
    const auto at = History::column<"report_time">("h").to_expr();
    const auto received = History::column<"received_at">("h").to_expr();
    ruvia::db_query history;
    history.select({ History::column<"id">("h").to_expr(), at, received })
        .from(History::table_name(), "h")
        .where((History::column<"device_id">("h").to_expr() == device) && History::column<"replayable">("h").is_true() && (at >= start) && ((at > start) || (received > after)))
        .order_by(at, ruvia::order_direction::desc)
        .add_order_by(received, ruvia::order_direction::desc)
        .limit(kRecentIds);
    const auto report = Expr::table_column("r", "report_time");
    const auto arrival = Expr::table_column("r", "received_at");
    query.select({ { "device_id", device.cast(Type::text) }, { "id", Expr::table_column("r", "id").cast(Type::text) }, { "at", milliseconds(report) }, { "received", milliseconds(arrival) } });
    ruvia::pg_query_builder(query).join(ruvia::pg_join_type::cross, history, "r", {}, { .lateral_ = true }).builder().where(State::column<"device_id">("s").in(ids)).add_order_by(device).add_order_by(report).add_order_by(arrival);
}

// 以刚读出的快照为起点；查询期间即使写入新快照，也不能跳过两者之间的帧。
// 同一观测时间按接收时间续读，旧快照没有接收时间时从该毫秒的第一帧开始。
void selectTail(ruvia::db_query_builder<History>& query, const ruvia::model_array<TailStart>& starts) {
    const ruvia::pg_source_column columns[]{ { "device_id", { Type::uuid } }, { "at", { Type::big_int } }, { "received", { Type::big_int } } };
    const auto device = History::column<"device_id">("h").to_expr();
    const auto at = History::column<"report_time">("h").to_expr();
    const auto received = History::column<"received_at">("h").to_expr();
    const auto start = persistence::timestamp(Expr::table_column("s", "at"));
    const auto after = Expr::table_column("s", "received");
    const auto match = (device == Expr::table_column("s", "device_id")) && (at >= start) && ((at > start) || after.is_null() || (received > persistence::timestamp(after)));
    query.select({ { "device_id", device.cast(Type::text) }, { "id", History::column<"id">("h").to_expr().cast(Type::text) }, { "at", milliseconds(at) }, { "received", milliseconds(received) }, { "layout_id", History::column<"layout_id">("h").to_expr().cast(Type::text) }, { "readings", History::column<"readings">("h").to_expr().cast(Type::text) }, { "quality", History::column<"quality">("h").to_expr().cast(Type::text) } });
    ruvia::pg_query_builder(query).join_function(ruvia::pg_join_type::inner, persistence::records(starts), "s", match, { .columns_ = columns });
    query.where(History::column<"backfill">("h").is_false()).add_order_by(device).add_order_by(at).add_order_by(received).add_order_by(History::column<"id">("h").to_expr());
}

} // namespace

// 只恢复仍以该帧为最新值的点位，其余位置补空且不会被引用。
void persistence::restoreSource(DeviceState& state, std::string_view deviceId, const SourceFrame& source, const LayoutCache& layouts) {
    auto frame = std::make_shared<Frame>();
    frame->deviceId = deviceId;
    frame->id = source.get<"id">().view();
    frame->at = source.get<"at">();
    frame->receivedAt = source.get<"received">();
    frame->layout = layouts.find(source.get<"layout">().view());
    const auto& readings = source.get<"readings">();
    const auto& points = source.get<"points">();
    frame->reserve(frame->layout->points.size());
    std::size_t next = 0;
    for (std::uint32_t ordinal = 0; ordinal < frame->layout->points.size(); ++ordinal) {
        if (points && (next == points->size() || (*points)[next] != ordinal)) {
            frame->append("null");
            continue;
        }
        frame->append(readings[next++].view());
        state.points.insert_or_assign(std::string(frame->layout->points[ordinal].get<"id">().view()), Reading{ frame, ordinal });
    }
    if (const auto& quality = source.get<"quality">()) {
        for (const auto& [ordinal, value] : *quality) {
            frame->setQuality(ruvia::parse_integer<std::uint32_t>(ordinal.view()).value(), value.view());
        }
    }
}

bool DeviceState::snapshotDue(std::int64_t nowMs) const noexcept {
    return nowMs >= saveAt_ || framesSinceSnapshot_ >= kSnapshotFrameLimit;
}

void DeviceState::snapshotSaved(std::string_view deviceId, std::int64_t nowMs) {
    saveAt_ = nextSnapshot(deviceId, nowMs);
    framesSinceSnapshot_ = 0;
}

void DeviceState::sequence(message::ParsedDeviceMessage& sample) const noexcept {
    if (sample.observedAtMs == reported && sample.occurredAtMs <= received) {
        sample.occurredAtMs = received + 1;
    }
}

bool DeviceState::observe(const FramePtr& frame, const Retention& retention) {
    const auto& layout = *frame->layout;
    if (layout.source != "derived" && frame->at >= reported) {
        constexpr auto max = (std::numeric_limits<std::int64_t>::max)();
        received = frame->at > reported ? frame->receivedAt : (std::max)(received, frame->receivedAt);
        reported = frame->at;
        until = reported > max - retention.onlineWindowMs ? max : reported + retention.onlineWindowMs;
    }
    if (frame->size() == 0) {
        return false;
    }
    ++framesSinceSnapshot_;
    bool changed = retention.everyReport;
    for (std::uint32_t ordinal = 0; ordinal < frame->size(); ++ordinal) {
        const auto id = layout.points[ordinal].get<"id">().view();
        auto slot = points.find(id);
        if (slot == points.end()) {
            points.emplace(id, Reading{ frame, ordinal });
            changed = true;
            continue;
        }
        auto& prior = slot->second;
        changed = changed || prior.value() != frame->value(ordinal);
        if (newer(*frame, *prior.frame)) {
            prior = Reading{ frame, ordinal };
        }
    }
    if (!changed) {
        return false;
    }
    const auto key = stream(layout);
    const auto anchor = anchors.find(key);
    if (anchor == anchors.end()) {
        anchors.emplace(key, frame->at);
        return true;
    }
    if (retention.intervalSeconds && (frame->at < anchor->second || static_cast<std::uint64_t>(frame->at) - static_cast<std::uint64_t>(anchor->second) < static_cast<std::uint64_t>(retention.intervalSeconds) * 1000)) {
        return false;
    }
    anchor->second = (std::max)(anchor->second, frame->at);
    return true;
}

bool DeviceState::processed(const ruvia::uuid& acquisitionId) const {
    return std::ranges::find(recent, acquisitionId, &Acquisition::id) != recent.end();
}

void DeviceState::remember(Acquisition acquisition) {
    if (recent.size() == kRecentIds) {
        recent.pop_front();
    }
    recent.push_back(acquisition);
}

ruvia::task<DeviceStates> loadStates(ruvia::db_executor database, LayoutCache& layouts, std::span<const std::string_view> ids, Restore mode) {
    auto oneShot = database.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot);
    auto snapshots = oneShot.repository<Device>().query_builder("d");
    selectSnapshots(snapshots, ids, mode);
    const auto rows = co_await snapshots.get_many<persistence::Snapshot>();
    std::vector<SourceFrames> sources(rows.size());
    std::vector<std::string> layoutIds;
    ruvia::model_array<TailStart> starts;
    starts.reserve(rows.size());
    for (std::size_t index = 0; index < rows.size(); ++index) {
        const auto& row = rows[index];
        if (!row.has_value<"latest">()) {
            continue;
        }
        if (row.get<"last_report_at_ms">() > 0) {
            auto& start = starts.emplace_back();
            start.set<"device_id">(ruvia::uuid{ row.get<"device_id">() }).set<"at">(row.get<"last_report_at_ms">());
            if (row.has_value<"received">()) {
                start.set<"received">(row.get<"received">());
            }
        }
        sources[index] = ruvia::parse_json<SourceFrames>(row.get<"latest">()).value();
        for (const auto& source : sources[index]) {
            layoutIds.emplace_back(source.get<"layout">().view());
        }
    }
    std::vector<persistence::TailFrame> tail;
    if (!starts.empty()) {
        auto query = database.repository<History>().query_builder("h");
        selectTail(query, starts);
        auto result = co_await query.get_many<persistence::TailFrame>();
        tail.assign(std::make_move_iterator(result.begin()), std::make_move_iterator(result.end()));
        for (const auto& frame : tail) {
            layoutIds.push_back(frame.get<"layout_id">());
        }
    }
    // 重放游标查询可能挂起；尾帧引用的布局也要一直保留到重放结束。
    const auto pinned = co_await layouts.load(database, layoutIds);

    DeviceStates states;
    std::vector<std::string_view> replay;
    for (std::size_t index = 0; index < rows.size(); ++index) {
        const auto& row = rows[index];
        auto& state = states[row.get<"device_id">()];
        state.link = row.get<"link_id">();
        if (!row.has_value<"latest">()) {
            continue;
        }
        state.reported = row.get<"last_report_at_ms">();
        state.until = row.get<"online_until_ms">();
        const bool hasCursor = row.has_value<"received">();
        if (hasCursor) {
            state.received = row.get<"received">();
        }
        for (const auto& source : sources[index]) {
            persistence::restoreSource(state, row.get<"device_id">(), source, layouts);
            if (!hasCursor && source.get<"at">() == state.reported) {
                state.received = (std::max)(state.received, source.get<"received">());
            }
        }
        if (mode == Restore::View) {
            continue;
        }
        const auto anchors = ruvia::parse_json<ruvia::model_map<std::int64_t>>(row.get<"anchors">()).value();
        for (const auto& [key, at] : anchors) {
            state.anchors.emplace(key.view(), at);
        }
        const auto window = ruvia::parse_json<persistence::ReplayWindow>(row.get<"recent">()).value();
        if (const auto& prefix = window.get<"ids">()) {
            for (const auto& id : *prefix) {
                state.remember({ id });
            }
        }
        if (window.get<"at">()) {
            replay.push_back(row.get<"device_id">());
        }
        state.calculation.restore(row.get<"derived">());
    }
    if (!replay.empty()) {
        auto query = oneShot.repository<State>().query_builder("s");
        selectReplayIds(query, replay);
        for (const auto& row : co_await query.get_many<persistence::ReplayId>()) {
            states.at(row.get<"device_id">()).remember({ ruvia::uuid{ row.get<"id">() }, row.get<"at">(), row.get<"received">() });
        }
    }
    for (const auto& row : tail) {
        auto frame = std::make_shared<Frame>();
        frame->deviceId = row.get<"device_id">();
        frame->id = row.get<"id">();
        frame->at = row.get<"at">();
        frame->receivedAt = row.get<"received">();
        frame->layout = layouts.find(row.get<"layout_id">());
        frame->restore(row.get<"readings">(), row.has_value<"quality">() ? std::string_view(row.get<"quality">()) : std::string_view{});
        auto& state = states.at(frame->deviceId);
        // 历史中的帧已经通过了保留策略，重放时只推进取值、活动时间和锚点。
        (void)state.observe(frame, { .onlineWindowMs = state.until - state.reported });
    }
    co_return states;
}

namespace {

// 取值在采集边界已验证。整帧直接复用数组；被后续帧覆盖的点位不写，序号仍按原布局。
void appendSource(std::string& out, const Frame& frame, const ruvia::model_array<std::uint32_t>& ordinals = {}) {
    out.append(R"({"layout":)");
    ruvia::append_json_string(out, frame.layout->id);
    out.append(R"(,"id":)");
    ruvia::append_json_string(out, frame.id);
    out.append(R"(,"at":)");
    ruvia::append_json(out, frame.at);
    out.append(R"(,"received":)");
    ruvia::append_json(out, frame.receivedAt);
    out.append(R"(,"readings":)");
    if (ordinals.empty()) {
        out.append(frame.valuesJson());
    } else {
        out.push_back('[');
        for (const auto ordinal : ordinals) {
            if (ordinal != ordinals[0]) {
                out.push_back(',');
            }
            out.append(frame.value(ordinal));
        }
        out.append(R"(],"points":)");
        ruvia::append_json(out, ordinals);
    }
    if (const auto quality = frame.qualityMap(); !quality.empty()) {
        out.append(R"(,"quality":)");
        ruvia::append_json(out, quality);
    }
    out.push_back('}');
}

void appendLatest(std::string& out, const DeviceState& state) {
    if (state.points.empty()) {
        return;
    }
    const auto& first = state.points.begin()->second.frame;
    if (first->size() == state.points.size() && std::ranges::all_of(state.points, [&first](const auto& point) {
            return point.second.frame == first;
        })) {
        appendSource(out, *first);
        return;
    }
    std::map<const Frame*, ruvia::model_array<std::uint32_t>> byFrame;
    for (const auto& [id, reading] : state.points) {
        byFrame[reading.frame.get()].emplace_back(reading.ordinal);
    }
    for (auto& [frame, ordinals] : byFrame) {
        if (frame != byFrame.begin()->first) {
            out.push_back(',');
        }
        if (ordinals.size() == frame->size()) {
            appendSource(out, *frame);
        } else {
            std::ranges::sort(ordinals);
            appendSource(out, *frame, ordinals);
        }
    }
}

persistence::ReplayWindow replayWindow(const DeviceState& state) {
    persistence::ReplayWindow window;
    window.set<"received">(state.received);
    if (state.recent.empty()) {
        return window;
    }
    // 最后一次乱序、未存历史或单独派生上报之前的顺序不能由历史推出。
    // 此后的有序后缀只存一个游标；正常秒采不再反复重写 256 个 UUID。
    const auto suffix = std::ranges::find(state.recent.rbegin(), state.recent.rend(), 0, &DeviceState::Acquisition::at).base();
    if (suffix != state.recent.begin()) {
        auto& prefix = window.ensure<"ids">();
        prefix.reserve(static_cast<std::size_t>(suffix - state.recent.begin()));
        for (auto it = state.recent.begin(); it != suffix; ++it) {
            prefix.emplace_back(it->id);
        }
    }
    if (suffix == state.recent.end()) {
        window.set<"at">(state.reported).set<"after">(state.received);
    } else {
        window.set<"at">(suffix->at).set<"after">(suffix->received - 1);
    }
    return window;
}

} // namespace

void SnapshotBatch::add(std::string_view deviceId, const DeviceState& state, std::optional<ruvia::json_value> sources) {
    if (count_++) {
        rows_.push_back(',');
    }
    rows_.append(R"({"device_id":)");
    const ruvia::uuid id{ deviceId };
    ruvia::append_json(rows_, id);
    rows_.append(R"(,"latest":[)");
    appendLatest(rows_, state);
    rows_.append(R"(],"anchors":{)");
    for (const auto& [key, at] : state.anchors) {
        if (key != state.anchors.begin()->first) {
            rows_.push_back(',');
        }
        ruvia::append_json_string(rows_, key);
        rows_.push_back(':');
        ruvia::append_json(rows_, at);
    }
    rows_.append(R"(},"recent":)");
    ruvia::append_json(rows_, replayWindow(state));
    rows_.append(R"(,"last_report_at_ms":)");
    ruvia::append_json(rows_, state.reported);
    rows_.append(R"(,"online_until_ms":)");
    ruvia::append_json(rows_, state.until);
    rows_.append(R"(,"derived":)").append(state.calculation.encode());
    if (const auto due = state.calculation.deadline()) {
        rows_.append(R"(,"derived_due_ms":)");
        ruvia::append_json(rows_, *due);
    }
    if (sources) {
        rows_.append(R"(,"sync_sources":)").append(sources->view());
        syncDevices_.push_back(id);
    }
    rows_.push_back('}');
}

std::string SnapshotBatch::finish() {
    rows_.push_back(']');
    return std::move(rows_);
}

void SnapshotBatch::append(const ruvia::db_executor& database, ruvia::db_pipeline& pipeline) {
    const ruvia::pg_source_column columns[]{ { "device_id", { Type::uuid } }, { "latest", { Type::jsonb } }, { "anchors", { Type::jsonb } }, { "recent", { Type::jsonb } }, { "last_report_at_ms", { Type::big_int } }, { "online_until_ms", { Type::big_int } }, { "derived", { Type::jsonb } }, { "derived_due_ms", { Type::big_int } }, { "sync_sources", { Type::jsonb } } };
    ruvia::pg_query batch;
    batch.select(Expr::star("batch")).from_function(Expr::call("jsonb_to_recordset", { Expr::value(finish()).cast(Type::jsonb) }), "batch", { .columns_ = columns });
    const auto existing = State::column<"sync_sources">(State::table_name()).to_expr();
    const auto incoming = State::column<"sync_sources">().excluded();
    const std::array<ruvia::borrowed_text, 1> key{ "device_id" };
    const std::array updates{
        State::column<"latest">().set_excluded(),
        State::column<"anchors">().set_excluded(),
        State::column<"recent">().set_excluded(),
        State::column<"last_report_at_ms">().set_excluded(),
        State::column<"online_until_ms">().set_excluded(),
        State::column<"derived">().set_excluded(),
        State::column<"derived_due_ms">().set_excluded(),
        State::column<"sync_sources">().set(Expr::coalesce({ Expr::call("jsonb_concat", { existing, incoming }), incoming, existing }))
    };
    auto insert = database.repository<State>().insert_builder();
    insert.insert_from({ "device_id", "latest", "anchors", "recent", "last_report_at_ms", "online_until_ms", "derived", "derived_due_ms", "sync_sources" }, batch.query())
        .on_conflict(ruvia::db_do_update{ ruvia::db_conflict_columns{ key }, { .update_set_ = updates } });
    pipeline.execute(insert.query());
    if (syncDevices_.empty()) {
        return;
    }

    // 必须在快照行已加锁后的下一条语句复核。若旧批次等待改绑提交，READ COMMITTED
    // 此时能看到新版本；若采集先写入，改绑方随后会从同一行删除旧键。无需锁规则行。
    using Rule = service::entities::DataSyncRuleEntity;
    const auto device = State::column<"device_id">("s").to_expr();
    const auto sources = State::column<"sync_sources">("s").to_expr();
    const auto rule = Expr::table_column("e", "key");
    const auto revision = ruvia::pg_expr::json_get_text(Expr::table_column("e", "value"), "revision");
    ruvia::pg_query obsolete;
    obsolete.select({ device, { "keys", Expr::aggregate("array_agg", { rule }) } })
        .from(State::table_name(), "s")
        .join_function(ruvia::pg_join_type::cross, Expr::call("jsonb_each", { sources }), "e", {}, { .lateral_ = true })
        .join(ruvia::db_join_type::left, Rule::table_name(), "r", (Rule::column<"source_device_id">("r").to_expr() == device) && (Rule::column<"id">("r").to_expr() == rule.cast(Type::uuid)) && (Rule::column<"status">("r") == "enabled") && Rule::column<"deleted_at">("r").is_null() && (Rule::column<"updated_at">("r").to_expr() == revision.cast(Type::timestamp_tz)))
        .where(State::column<"device_id">("s").in(syncDevices_))
        .and_where(Rule::column<"id">("r").is_null())
        .add_group_by({ device });
    const auto kept = ruvia::pg_expr::binary(sources, ruvia::pg_binary_operator::json_delete, Expr::table_column("o", "keys"));
    auto prune = database.repository<State>().update_builder("s");
    prune.with("obsolete", obsolete.query()).set(State::column<"sync_sources">().set(Expr::null_if(kept, Expr::value("{}").cast(Type::jsonb))));
    ruvia::pg_write_query_builder(prune).update_from_cte("obsolete", "o").builder().where(device == Expr::table_column("o", "device_id"));
    pipeline.execute(prune.query());
}

std::int64_t nextSnapshot(std::string_view deviceId, std::int64_t nowMs) {
    const auto phase = static_cast<std::int64_t>(std::hash<std::string_view>{}(deviceId) % static_cast<std::size_t>(kSnapshotIntervalMs));
    const auto earliest = nowMs + 1000;
    return earliest + (phase - earliest % kSnapshotIntervalMs + kSnapshotIntervalMs) % kSnapshotIntervalMs;
}

} // namespace service::telemetry
