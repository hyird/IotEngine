#include "service/features/telemetry/state/state.processor.h"

#include <algorithm>
#include <array>
#include <limits>
#include <utility>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>

#include "service/features/telemetry/state/state.entity.h"

namespace service::telemetry {
namespace {

using Device = device::entities::DeviceEntity;
using State = device::entities::TelemetryStateEntity;
using History = device::entities::TelemetryFrameEntity;
using Expr = ruvia::db_expr;
using Type = ruvia::db_data_type;
using SourceFrames = ruvia::model_array<persistence::SourceFrame>;

// 覆盖 MQTT 和 Edge 单会话在途窗口。不同采集源可生成尾部相同的 UUID。
constexpr std::size_t kRecentIds = 256;

std::string_view stream(const FrameLayout& layout) {
    return layout.source == "derived" ? std::string_view("derived") : layout.modelId.empty() ? std::string_view("device")
                                                                                             : std::string_view(layout.modelId);
}

void increaseEpochs(ruvia::db_write_query_builder<State>& insert, std::span<const std::string_view> ids) {
    ruvia::db_query devices;
    devices.select(Device::column<"id">("d").to_expr()).from(Device::table_name(), "d").where(Device::column<"id">("d").in(ids)).and_where(Device::column<"deleted_at">("d").is_null()).add_order_by(Device::column<"id">("d").to_expr());
    const std::array<ruvia::borrowed_text, 1> key{ "device_id" };
    const std::array<ruvia::db_assignment, 1> next{ State::column<"epoch">().set(State::column<"epoch">(State::table_name()).to_expr() + Expr::value(std::int64_t{ 1 })) };
    insert.insert_from({ "device_id" }, devices).on_conflict({ .conflict_target_ = key, .update_set_ = next });
}

void selectSnapshots(ruvia::db_query_builder<Device>& query, std::span<const std::string_view> ids, Restore mode) {
    const auto ownerField = [mode](const auto& column) {
        return (mode == Restore::View ? Expr::null() : column.to_expr()).cast(Type::text);
    };
    query.select({ Device::column<"id">("d").coalesce_text("", "device_id"), Device::column<"link_id">("d").coalesce_text(), State::column<"epoch">("s").select(), { "latest", State::column<"latest">("s").to_expr().cast(Type::text) }, { "anchors", ownerField(State::column<"anchors">("s")) }, { "recent", ownerField(State::column<"recent">("s")) }, State::column<"last_report_at_ms">("s").select(), State::column<"online_until_ms">("s").select(), { "derived", ownerField(State::column<"derived">("s")) } })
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

// 每台设备只沿主键取快照时间以后的几行。
void selectTail(ruvia::db_query_builder<State>& query, std::span<const std::string_view> ids) {
    const auto at = History::column<"report_time">("h").to_expr();
    ruvia::db_query tail;
    tail.select({ History::column<"id">("h").to_expr(), at, History::column<"received_at">("h").to_expr(), History::column<"layout_id">("h").to_expr(), History::column<"readings">("h").to_expr(), History::column<"quality">("h").to_expr() })
        .from(History::table_name(), "h")
        .where((History::column<"device_id">("h").to_expr() == State::column<"device_id">("s").to_expr()) && (at >= persistence::timestamp(State::column<"last_report_at_ms">("s").to_expr())) && History::column<"backfill">("h").is_false());
    const auto field = [](std::string_view name) {
        return Expr::table_column("f", name);
    };
    query.select({ { "device_id", State::column<"device_id">("s").to_expr().cast(Type::text) }, { "id", field("id").cast(Type::text) }, { "at", milliseconds(field("report_time")) }, { "received", milliseconds(field("received_at")) }, { "layout_id", field("layout_id").cast(Type::text) }, { "readings", field("readings").cast(Type::text) }, { "quality", field("quality").cast(Type::text) } });
    ruvia::pg_query_builder(query).join(ruvia::pg_join_type::cross, tail, "f", {}, { .lateral_ = true }).builder().where(State::column<"device_id">("s").in(ids)).and_where(State::column<"last_report_at_ms">("s").to_expr() > Expr::value(std::int64_t{ 0 })).add_order_by(State::column<"device_id">("s").to_expr()).add_order_by(field("report_time")).add_order_by(field("received_at")).add_order_by(field("id"));
}

// 只恢复仍以该帧为最新值的点位，其余位置补空且不会被引用。
void restoreSource(DeviceState& state, std::string_view deviceId, const persistence::SourceFrame& source, const LayoutCache& layouts) {
    auto frame = std::make_shared<Frame>();
    frame->deviceId = deviceId;
    frame->id = source.get<"id">().view();
    frame->at = source.get<"at">();
    frame->receivedAt = source.get<"received">();
    frame->layout = layouts.find(source.get<"layout">().view());
    const auto& readings = source.get<"readings">();
    const auto& points = source.get<"points">();
    std::vector<std::uint32_t> ordinals;
    std::size_t next = 0;
    for (std::uint32_t ordinal = 0; ordinal < frame->layout->points.size(); ++ordinal) {
        if (points && (next == points->size() || (*points)[next] != ordinal)) {
            frame->append("null");
            continue;
        }
        frame->append(readings[next++].view());
        ordinals.push_back(ordinal);
    }
    if (const auto& quality = source.get<"quality">()) {
        for (const auto& [ordinal, value] : *quality) {
            frame->setQuality(ruvia::parse_integer<std::uint32_t>(ordinal.view()).value(), value.view());
        }
    }
    const FramePtr shared = std::move(frame);
    for (const auto ordinal : ordinals) {
        state.points.insert_or_assign(std::string(shared->layout->points[ordinal].get<"id">().view()), Reading{ shared, ordinal });
    }
}

} // namespace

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
    std::vector<persistence::Snapshot> rows;
    if (mode == Restore::Claim) {
        rows = co_await database.in_transaction([ids](ruvia::db_transaction& transaction) -> ruvia::task<std::vector<persistence::Snapshot>> {
            auto insert = transaction.repository<State>().insert_builder();
            increaseEpochs(insert, ids);
            (void)co_await insert.execute();
            auto query = transaction.repository<Device>().query_builder("d");
            selectSnapshots(query, ids, Restore::Claim);
            auto result = co_await query.get_many<persistence::Snapshot>();
            co_return std::vector<persistence::Snapshot>(std::make_move_iterator(result.begin()), std::make_move_iterator(result.end()));
        });
    } else {
        auto query = database.repository<Device>().query_builder("d");
        selectSnapshots(query, ids, mode);
        auto result = co_await query.get_many<persistence::Snapshot>();
        rows.assign(std::make_move_iterator(result.begin()), std::make_move_iterator(result.end()));
    }
    std::vector<SourceFrames> sources(rows.size());
    std::vector<std::string> layoutIds;
    bool reported = false;
    for (std::size_t index = 0; index < rows.size(); ++index) {
        if (!rows[index].has_value<"latest">()) {
            continue;
        }
        reported |= rows[index].get<"last_report_at_ms">() > 0;
        sources[index] = ruvia::parse_json<SourceFrames>(rows[index].get<"latest">()).value();
        for (const auto& source : sources[index]) {
            layoutIds.emplace_back(source.get<"layout">().view());
        }
    }
    std::vector<persistence::TailFrame> tail;
    if (reported) {
        auto query = database.repository<State>().query_builder("s");
        selectTail(query, ids);
        auto result = co_await query.get_many<persistence::TailFrame>();
        tail.assign(std::make_move_iterator(result.begin()), std::make_move_iterator(result.end()));
        for (const auto& frame : tail) {
            layoutIds.push_back(frame.get<"layout_id">());
        }
    }
    co_await layouts.load(database, layoutIds);

    DeviceStates states;
    std::vector<std::string_view> replay;
    for (std::size_t index = 0; index < rows.size(); ++index) {
        const auto& row = rows[index];
        auto& state = states[row.get<"device_id">()];
        state.link = row.get<"link_id">();
        if (!row.has_value<"epoch">()) {
            continue;
        }
        state.epoch = row.get<"epoch">();
        state.reported = row.get<"last_report_at_ms">();
        state.until = row.get<"online_until_ms">();
        for (const auto& source : sources[index]) {
            restoreSource(state, row.get<"device_id">(), source, layouts);
            if (source.get<"at">() == state.reported) {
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
        auto query = database.repository<State>().query_builder("s");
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

void SnapshotBatch::add(std::string_view deviceId, const DeviceState& state, std::optional<ruvia::json_value> sources) {
    auto& row = rows_.emplace_back();
    row.set<"device_id">(ruvia::uuid{ deviceId }).set<"last_report_at_ms">(state.reported).set<"online_until_ms">(state.until).set<"derived">(ruvia::json_value::parse(state.calculation.encode()).value());
    if (sources) {
        row.set<"sync_sources">(std::move(*sources));
    }
    if (const auto due = state.calculation.deadline()) {
        row.set<"derived_due_ms">(*due);
    }
    std::map<const Frame*, std::vector<std::uint32_t>> byFrame;
    for (const auto& [id, reading] : state.points) {
        byFrame[reading.frame.get()].push_back(reading.ordinal);
    }
    auto& latest = row.ensure<"latest">();
    latest.reserve(byFrame.size());
    for (auto& [frame, ordinals] : byFrame) {
        std::ranges::sort(ordinals);
        auto& source = latest.emplace_back();
        source.set<"layout">(frame->layout->id).set<"id">(frame->id).set<"at">(frame->at).set<"received">(frame->receivedAt);
        if (ordinals.size() != frame->size()) {
            auto& points = source.ensure<"points">();
            points.reserve(ordinals.size());
            for (const auto ordinal : ordinals) {
                points.emplace_back(ordinal);
            }
        }
        auto& readings = source.ensure<"readings">();
        readings.reserve(ordinals.size());
        for (const auto ordinal : ordinals) {
            readings.emplace_back(ruvia::json_value::parse(frame->value(ordinal)).value());
        }
        if (auto quality = frame->qualityMap(); !quality.empty()) {
            source.set<"quality">(std::move(quality));
        }
    }
    auto& anchors = row.ensure<"anchors">();
    for (const auto& [key, at] : state.anchors) {
        anchors.insert_or_assign(key, at);
    }
    auto& window = row.ensure<"recent">();
    if (state.recent.empty()) {
        return;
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
}

void SnapshotBatch::save(ruvia::db_write_query_builder<State>& update) const {
    const ruvia::pg_source_column columns[]{ { "device_id", { Type::uuid } }, { "latest", { Type::jsonb } }, { "anchors", { Type::jsonb } }, { "recent", { Type::jsonb } }, { "last_report_at_ms", { Type::big_int } }, { "online_until_ms", { Type::big_int } }, { "derived", { Type::jsonb } }, { "derived_due_ms", { Type::big_int } }, { "sync_sources", { Type::jsonb } } };
    ruvia::pg_query batch;
    batch.select(Expr::star("batch")).from_function(persistence::records(rows_), "batch", { .columns_ = columns });
    const auto field = [](std::string_view name) {
        return Expr::table_column("b", name);
    };
    update.with("incoming", batch.query())
        .set(State::column<"latest">().set(field("latest")))
        .set(State::column<"anchors">().set(field("anchors")))
        .set(State::column<"recent">().set(field("recent")))
        .set(State::column<"last_report_at_ms">().set(field("last_report_at_ms")))
        .set(State::column<"online_until_ms">().set(field("online_until_ms")))
        .set(State::column<"derived">().set(field("derived")))
        .set(State::column<"derived_due_ms">().set(field("derived_due_ms")))
        .set(State::column<"sync_sources">().set(Expr::coalesce({ Expr::call("jsonb_concat", { State::column<"sync_sources">("s").to_expr(), field("sync_sources") }), field("sync_sources"), State::column<"sync_sources">("s").to_expr() })));
    ruvia::pg_write_query_builder(update).update_from_cte("incoming", "b").builder().where(State::column<"device_id">("s").to_expr() == field("device_id"));
}

std::int64_t nextSnapshot(std::string_view deviceId, std::int64_t nowMs) {
    const auto phase = static_cast<std::int64_t>(std::hash<std::string_view>{}(deviceId) % static_cast<std::size_t>(kSnapshotIntervalMs));
    const auto earliest = nowMs + 1000;
    return earliest + (phase - earliest % kSnapshotIntervalMs + kSnapshotIntervalMs) % kSnapshotIntervalMs;
}

} // namespace service::telemetry
