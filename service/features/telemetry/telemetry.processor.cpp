#include "service/features/telemetry/telemetry.processor.h"

#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>
#include <tuple>
#include <utility>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/model_json.h>

#include "service/common/worker/identity.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/features/telemetry/telemetry.entity.h"
#include "service/modules/device/device.tables.entity.h"

namespace service::telemetry {
namespace {
using Input = message::ParsedDeviceMessage;
using Observation = contract::Observation;
using Frame = device::entities::TelemetryFrameEntity;
using State = device::entities::TelemetryStateEntity;
using Device = device::entities::DeviceEntity;
using Expr = ruvia::db_expr;
using Type = ruvia::db_data_type;
using Point = latest::persistence::CheckpointPoint;
using Points = ruvia::model_map<Point>;
using Anchors = ruvia::model_map<std::int64_t>;

RUVIA_MODEL(StateRow, RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(points, Points), RUVIA_REQUIRED_FIELD(anchors, Anchors), RUVIA_REQUIRED_FIELD(last_sequence, ruvia::model_string), RUVIA_REQUIRED_FIELD(last_report_at_ms, std::int64_t), RUVIA_REQUIRED_FIELD(online_until_ms, std::int64_t), RUVIA_REQUIRED_FIELD(derived, ruvia::json_value), RUVIA_OPTIONAL_FIELD(derived_due_ms, std::int64_t));

struct Checkpoint final {
    std::string link;
    Points points;
    Anchors anchors;
    std::string sequence;
    std::int64_t reported{};
    std::int64_t until{};
    derived::Checkpoint calculation;
};

struct DeviceBatch final {
    Checkpoint* state{};
    std::vector<std::size_t> inputs;
    bool restore{};
    bool replay{};
};

using Devices = std::map<std::string_view, DeviceBatch, std::less<>>;

// A PEL retry after COMMIT needs the original window to reproduce the same
// derived events for unfinished consumers, not another advance of the window.
ruvia::task<void> restore(ruvia::web_worker_context& context, Devices& devices, const std::vector<Input>& inputs) {
    std::vector<std::string_view> missing;
    for (const auto& [id, device] : devices) {
        if (device.restore) {
            missing.push_back(id);
        }
    }
    if (missing.empty()) {
        co_return;
    }
    auto query = ruvia::db(context).repository<Device>().query_builder("d");
    query.select({ Device::column<"id">("d").coalesce_text("", "device_id"), Device::column<"link_id">("d").coalesce_text(), { "points", State::column<"points">("s").to_expr().cast(Type::text) }, { "anchors", State::column<"anchors">("s").to_expr().cast(Type::text) }, State::column<"last_sequence">("s").select(), State::column<"last_report_at_ms">("s").select(), State::column<"online_until_ms">("s").select(), { "derived", State::column<"derived">("s").to_expr().cast(Type::text) }, { "derived_base", State::column<"derived_base">("s").to_expr().cast(Type::text) } })
        .join<State>(ruvia::db_join_type::left, "s", State::column<"device_id">("s") == Device::column<"id">("d"))
        .where(Device::column<"id">("d").in(missing));
    for (const auto& row : co_await query.get_many<persistence::Checkpoint>()) {
        auto& batch = devices.at(row.get<"device_id">());
        auto& state = *batch.state;
        state = {};
        state.link = row.get<"link_id">();
        if (!row.has_value<"last_sequence">()) {
            continue;
        }
        state.sequence = row.get<"last_sequence">();
        state.reported = row.get<"last_report_at_ms">();
        state.until = row.get<"online_until_ms">();
        state.points = ruvia::parse_json<Points>(row.get<"points">()).value();
        state.anchors = ruvia::parse_json<Anchors>(row.get<"anchors">()).value();
        batch.replay = inputs[batch.inputs.back()].sequence == state.sequence;
        state.calculation.restore(batch.replay ? row.get<"derived_base">() : row.get<"derived">());
    }
}

// History deliberately contains no directory or control metadata. Keep JSON
// numeric literals intact; only historical booleans use the API's 0/1 form.
RUVIA_MODEL(FramePoint, RUVIA_REQUIRED_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(unit, ruvia::model_string), RUVIA_REQUIRED_FIELD(value_type, ruvia::model_string), RUVIA_REQUIRED_FIELD(quality, ruvia::model_string));
RUVIA_MODEL(FrameRow, RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(observed, std::int64_t), RUVIA_REQUIRED_FIELD(id, ruvia::uuid), RUVIA_REQUIRED_FIELD(link_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(connection_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(protocol, ruvia::model_string), RUVIA_REQUIRED_FIELD(source, ruvia::model_string), RUVIA_REQUIRED_FIELD(occurred, std::int64_t), RUVIA_OPTIONAL_FIELD(function_code, ruvia::json_value), RUVIA_REQUIRED_FIELD(raw_payload_hex, ruvia::model_array<ruvia::model_string>), RUVIA_OPTIONAL_FIELD(model_id, ruvia::uuid), RUVIA_OPTIONAL_FIELD(configuration_digest, ruvia::model_string), RUVIA_REQUIRED_FIELD(points, ruvia::model_map<FramePoint>));

std::string_view text(const auto& value, std::string_view fallback = {}) {
    return value ? value->view() : fallback;
}

void appendPayload(FrameRow& row, const Input& input) {
    auto& payloads = row.ensure<"raw_payload_hex">();
    payloads.reserve(input.rawPayloads.size());
    for (const auto& payload : input.rawPayloads) {
        payloads.emplace_back(ruvia::encode_upper_hex(std::as_bytes(std::span(payload))));
    }
}

void appendFrame(FrameRow& row, const Observation& observation) {
    const auto& input = observation.input;
    row.set<"device_id">(ruvia::uuid{ input.deviceId }).set<"observed">(input.observedAtMs).set<"id">(ruvia::uuid{ input.acquisitionId }).set<"link_id">(ruvia::uuid{ input.linkId }).set<"connection_id">(ruvia::uuid{ input.connectionId }).set<"protocol">(input.protocol).set<"source">(input.source).set<"occurred">(input.occurredAtMs);
    if (!input.modelId.empty()) {
        row.set<"model_id">(ruvia::uuid{ input.modelId });
    }
    if (!input.configurationDigest.empty()) {
        row.set<"configuration_digest">(input.configurationDigest);
    }
    if (const auto& code = observation.report.get<"function_code">()) {
        row.set<"function_code">(code->clone());
    }
    appendPayload(row, input);
    auto& points = row.ensure<"points">();
    const auto& readings = observation.report.get<"values">();
    points.reserve(readings.size());
    for (const auto& [key, sample] : readings) {
        const auto& value = sample.get<"value">();
        FramePoint point;
        point.set<"name">(text(sample.get<"name">(), key.view())).set<"unit">(text(sample.get<"unit">())).set<"value_type">(text(sample.get<"value_type">(), value ? contract::pointValueType(*value) : "null")).set<"quality">(text(sample.get<"quality">(), value ? "good" : "missing"));
        if (!value) {
            point.set_null<"value">();
        } else if (value->is_boolean()) {
            point.set<"value">(ruvia::json_value::parse(value->get<bool>().value() ? "1" : "0").value());
        } else {
            point.set<"value">(value->clone());
        }
        points.insert_or_assign(key.view(), std::move(point));
    }
}

Expr timestamp(const Expr& milliseconds) {
    return Expr::call("to_timestamp", { milliseconds.cast(Type::double_) / 1000.0 });
}

Expr records(const auto& rows) {
    return Expr::call("jsonb_to_recordset", { Expr::value(ruvia::to_json(rows)).cast(Type::jsonb) });
}

auto historyInsert(ruvia::db_transaction& tx, const ruvia::model_array<FrameRow>& rows, bool hasPayload) {
    const ruvia::pg_source_column columns[]{ { "device_id", { Type::uuid } }, { "observed", { Type::big_int } }, { "id", { Type::uuid } }, { "link_id", { Type::uuid } }, { "connection_id", { Type::uuid } }, { "protocol", { Type::text } }, { "source", { Type::text } }, { "occurred", { Type::big_int } }, { "function_code", { Type::text } }, { "raw_payload_hex", { Type::jsonb } }, { "model_id", { Type::uuid } }, { "configuration_digest", { Type::text } }, { "points", { Type::jsonb } } };
    ruvia::pg_query frames;
    for (const auto name : { "device_id", "observed", "id", "link_id", "connection_id", "protocol", "source", "occurred", "function_code", "raw_payload_hex", "model_id", "configuration_digest", "points" }) {
        const auto column = Expr::column(name);
        frames.add_select(std::string_view(name) == "observed" || std::string_view(name) == "occurred" ? timestamp(column) : column);
    }
    frames.from_function(records(rows), "batch", { .columns_ = columns });
    auto insert = tx.repository<Frame>().insert_builder();
    insert.insert_from({ "device_id", "report_time", "id", "link_id", "connection_id", "protocol", "source", "occurred_at", "function_code", "raw_payload_hex", "model_id", "configuration_digest", "points" }, frames.query());
    const std::array<ruvia::borrowed_text, 3> keys{ "device_id", "report_time", "id" };
    if (hasPayload) {
        const auto raw = Frame::column<"raw_payload_hex">();
        const std::array<ruvia::db_assignment, 1> updates{ raw.set_excluded() };
        const auto fill = (Expr::call("jsonb_array_length", { raw.to_expr() }) == 0) && (Expr::call("jsonb_array_length", { raw.excluded() }) > 0);
        insert.on_conflict({ .conflict_target_ = keys, .update_set_ = updates, .update_where_ = fill });
    } else {
        insert.on_conflict({ .conflict_target_ = keys, .do_nothing_ = true });
    }
    return insert;
}

auto checkpointInsert(ruvia::db_transaction& tx, const ruvia::model_array<StateRow>& rows) {
    const ruvia::pg_source_column columns[]{ { "device_id", { Type::uuid } }, { "points", { Type::jsonb } }, { "anchors", { Type::jsonb } }, { "last_sequence", { Type::text } }, { "last_report_at_ms", { Type::big_int } }, { "online_until_ms", { Type::big_int } }, { "derived", { Type::jsonb } }, { "derived_due_ms", { Type::big_int } } };
    ruvia::pg_query query;
    query.select(Expr::star("batch")).from_function(records(rows), "batch", { .columns_ = columns });
    const auto table = State::table_name();
    const std::array<ruvia::borrowed_text, 1> key{ "device_id" };
    const std::array<ruvia::db_assignment, 8> updates{ State::column<"points">().set_excluded(), State::column<"anchors">().set_excluded(), State::column<"last_sequence">().set_excluded(), State::column<"last_report_at_ms">().set_excluded(), State::column<"online_until_ms">().set_excluded(), State::column<"derived_base">().set(State::column<"derived">(table).to_expr()), State::column<"derived">().set_excluded(), State::column<"derived_due_ms">().set_excluded() };
    auto insert = tx.repository<State>().insert_builder();
    insert.insert_from({ "device_id", "points", "anchors", "last_sequence", "last_report_at_ms", "online_until_ms", "derived", "derived_due_ms" }, query.query())
        .on_conflict({ .conflict_target_ = key, .update_set_ = updates, .update_where_ = State::column<"last_sequence">().excluded() > State::column<"last_sequence">(table).to_expr() });
    return insert;
}

// A raw retransmission repairs an existing frame only. It must not bypass
// change or interval filtering by creating a previously rejected observation.
auto repairPayloads(ruvia::db_transaction& tx, const ruvia::model_array<FrameRow>& rows) {
    const ruvia::pg_source_column columns[]{ { "device_id", { Type::uuid } }, { "observed", { Type::big_int } }, { "id", { Type::uuid } }, { "raw_payload_hex", { Type::jsonb } } };
    ruvia::pg_query batch;
    batch.select(Expr::star("batch")).from_function(records(rows), "batch", { .columns_ = columns });
    auto update = tx.repository<Frame>().update_builder("f");
    update.with("raw", batch.query()).set(Frame::column<"raw_payload_hex">().set(Expr::table_column("r", "raw_payload_hex")));
    ruvia::pg_write_query_builder(update).update_from_cte("raw", "r").builder().where(Frame::column<"device_id">("f").to_expr() == Expr::table_column("r", "device_id")).and_where(Frame::column<"id">("f").to_expr() == Expr::table_column("r", "id")).and_where(Frame::column<"report_time">("f").to_expr() == timestamp(Expr::table_column("r", "observed"))).and_where(Expr::call("jsonb_array_length", { Frame::column<"raw_payload_hex">("f").to_expr() }) == 0);
    return update;
}

struct Writes final {
    ruvia::model_array<FrameRow> frames;
    ruvia::model_array<FrameRow> repairs;
    ruvia::model_array<StateRow> states;
    bool raw{};
};

ruvia::task<void> persist(ruvia::db_transaction& tx, const Writes& writes) {
    auto pipeline = tx.pipeline();
    if (!writes.frames.empty()) {
        auto insert = historyInsert(tx, writes.frames, writes.raw);
        pipeline.execute(insert.query());
    }
    if (!writes.repairs.empty()) {
        auto update = repairPayloads(tx, writes.repairs);
        pipeline.execute(update.query());
    }
    if (!writes.states.empty()) {
        auto insert = checkpointInsert(tx, writes.states);
        pipeline.execute(insert.query());
    }
    const auto result = co_await pipeline.flush();
    if (!writes.states.empty() && result.back().exec().affected_rows() != writes.states.size()) {
        throw std::runtime_error("telemetry partition changed ownership during commit");
    }
}

bool observe(Checkpoint& state, const Observation& observation) {
    const auto& input = observation.input;
    if (input.source != "derived" && input.observedAtMs >= state.reported) {
        state.reported = input.observedAtMs;
        constexpr auto max = (std::numeric_limits<std::int64_t>::max)();
        state.until = state.reported > max - input.onlineWindowMs ? max : state.reported + input.onlineWindowMs;
    }
    if (observation.activityOnly()) {
        return false;
    }
    bool changed = input.storagePolicy == "report";
    for (const auto& [key, sample] : observation.report.get<"values">()) {
        const auto* prior = state.points.find(key.view());
        const auto& value = sample.get<"value">();
        if (!changed) {
            const auto* old = prior && prior->has_value<"value">() ? &*prior->get<"value">() : nullptr;
            changed = !prior || (old != nullptr) != static_cast<bool>(value) || (old && old->view() != value->view());
        }
        if (prior && (prior->get<"at">() > input.observedAtMs || (prior->get<"at">() == input.observedAtMs && prior->get<"seq">().view() >= input.sequence))) {
            continue;
        }
        Point point;
        point.set<"at">(input.observedAtMs).set<"seq">(input.sequence).set<"id">(input.acquisitionId).set<"source">(input.source).set<"quality">(text(sample.get<"quality">(), value ? "good" : "missing"));
        if (value) {
            point.set<"value">(value->clone());
        } else {
            point.set_null<"value">();
        }
        if (const auto& name = sample.get<"name">()) {
            point.set<"name">(name->view());
        }
        if (const auto& unit = sample.get<"unit">()) {
            point.set<"unit">(unit->view());
        }
        if (const auto& type = sample.get<"dataType">()) {
            point.set<"dataType">(type->view());
        }
        if (const auto& exact = sample.get<"value_text">()) {
            point.set<"value_text">(exact->view());
        }
        if (const auto& visible = sample.get<"visible">()) {
            point.set<"visible">(*visible);
        }
        state.points.insert_or_assign(key.view(), std::move(point));
    }
    if (!changed || (input.source == "derived" && !input.configurationDigest.empty())) {
        return false;
    }
    const std::string_view stream = input.source == "derived" ? "derived" : input.modelId.empty() ? "device"
                                                                                                  : std::string_view(input.modelId);
    auto* anchor = state.anchors.find(stream);
    if (anchor && input.storageIntervalSeconds && (input.observedAtMs < *anchor || static_cast<std::uint64_t>(input.observedAtMs) - static_cast<std::uint64_t>(*anchor) < static_cast<std::uint64_t>(input.storageIntervalSeconds) * 1000)) {
        return false;
    }
    if (!anchor || input.observedAtMs > *anchor) {
        state.anchors.insert_or_assign(stream, input.observedAtMs);
    }
    return true;
}

void stageDevice(CommittedBatch& batch, const DeviceBatch& device, std::span<const message::StreamMessage> messages, Writes& writes) {
    auto& state = *device.state;
    const auto first = batch.observations.size();
    const auto& last = batch.inputs[device.inputs.back()];
    const auto previous = state.sequence;
    bool history = false;
    bool advanced = false;
    for (const auto index : device.inputs) {
        auto& input = batch.inputs[index];
        if (state.link.empty() || (!input.historyOnly && input.linkId != state.link && input.eventKind != "derived_expiry")) {
            continue;
        }
        if (messages[index].get("raw_replay") == "1") {
            if (!input.rawPayloads.empty()) {
                appendFrame(writes.repairs.emplace_back(), Observation(input, true));
                history = true;
            }
            continue;
        }
        if (!device.replay && input.sequence <= previous) {
            continue;
        }
        if (input.historyOnly) {
            const Observation observation(input);
            if (!observation.activityOnly() && !(input.source == "derived" && !input.configurationDigest.empty())) {
                if (!device.replay) {
                    appendFrame(writes.frames.emplace_back(), observation);
                }
                history = true;
            }
            continue;
        }
        advanced = true;
        auto output = state.calculation.advance(input);
        if (input.eventKind == "skip") {
            continue;
        }
        auto& observation = batch.observations.emplace_back(input);
        if (observation.activityOnly()) {
            input.eventKind = "activity";
        }
        if (output) {
            batch.observations.emplace_back(batch.generated.emplace_back(std::move(*output)));
        }
    }
    const auto samples = std::span(batch.observations).subspan(first);
    if (device.replay) {
        // The original storage decisions have committed, including filtered
        // change samples. Only downstream idempotent work is retried.
        history |= !samples.empty();
    } else if (advanced) {
        std::vector<const Observation*> ordered;
        if (samples.size() > 1) {
            ordered.reserve(samples.size());
            for (const auto& sample : samples) {
                ordered.push_back(&sample);
            }
            std::ranges::sort(ordered, [](const auto* a, const auto* b) {
                return std::tie(a->input.observedAtMs, a->input.sequence) < std::tie(b->input.observedAtMs, b->input.sequence);
            });
        }
        for (std::size_t i = 0; i < samples.size(); ++i) {
            const auto& sample = ordered.empty() ? samples[i] : *ordered[i];
            if (observe(state, sample)) {
                appendFrame(writes.frames.emplace_back(), sample);
                history = true;
            }
        }
        state.sequence = last.sequence;
        auto& row = writes.states.emplace_back();
        row.set<"device_id">(ruvia::uuid{ last.deviceId }).set<"points">(std::move(state.points)).set<"anchors">(std::move(state.anchors)).set<"last_sequence">(state.sequence).set<"last_report_at_ms">(state.reported).set<"online_until_ms">(state.until).set<"derived">(ruvia::json_value::parse(state.calculation.encode()).value());
        if (const auto due = state.calculation.deadline()) {
            row.set<"derived_due_ms">(*due);
        }
    }
    if (history) {
        batch.history.push_back(last.deviceId);
    }
}

ruvia::task<void> eraseDevice(ruvia::context& context, std::string_view id) {
    const std::string ids[]{ std::string(id) };
    context.worker_state<latest::LiveView>().invalidate(ids);
    co_await latest::eraseDevice(ruvia::redis(context), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, id);
}
} // namespace

struct TelemetryProcessor::Partition final {
    std::map<std::string, Checkpoint, std::less<>> devices;
};

TelemetryProcessor::TelemetryProcessor() = default;
TelemetryProcessor::~TelemetryProcessor() = default;

ruvia::task<CommittedBatch> TelemetryProcessor::apply(ruvia::web_worker_context& context, std::span<const message::StreamMessage> messages, derived::DerivedRuntime& timers) {
    const auto version = messages.front().get("partition_version");
    if (version.empty() || version.size() > 10) {
        throw std::runtime_error("invalid telemetry layout");
    }
    if (version_ != version) {
        partitions_.clear();
        version_ = version;
    }
    const auto prefix = std::string(10 - version.size(), '0') + version_ + ':';
    CommittedBatch batch;
    batch.inputs.reserve(messages.size());
    batch.observations.reserve(2 * messages.size());
    Devices devices;
    std::string_view partition;
    Partition* lane = nullptr;
    for (const auto& message : messages) {
        const auto key = message.get("partition_id");
        if (!lane || partition != key) {
            partition = key;
            auto& slot = partitions_[std::string(key)];
            // PEL reassignment, retry and ownership changes explicitly reset a
            // lane. Bound idle state even when devices are continuously replaced.
            if (!slot || message.get("partition_reset") == "1" || slot->devices.size() >= 8192) {
                slot = std::make_unique<Partition>();
            }
            lane = slot.get();
        }
        auto& input = batch.inputs.emplace_back(message::parsedFrom(message));
        input.sequence = prefix + contract::streamSequence(message.id);
        input.deviceId = ruvia::uuid{ input.deviceId }.to_string();
        auto [it, inserted] = devices.try_emplace(input.deviceId);
        if (inserted) {
            auto [entry, cold] = lane->devices.try_emplace(input.deviceId);
            it->second.state = &entry->second;
            it->second.restore = cold || entry->second.link != input.linkId;
        }
        it->second.inputs.push_back(batch.inputs.size() - 1);
    }
    co_await configuration::fenceAcquisition(context, batch.inputs);
    co_await timers.fence(context, batch.inputs);
    co_await restore(context, devices, batch.inputs);
    Writes writes;
    writes.frames.reserve(messages.size());
    writes.states.reserve(devices.size());
    batch.generated.reserve(std::ranges::count_if(batch.inputs, [](const Input& input) {
        return !input.derivedJson.empty();
    }));
    for (const auto& [id, device] : devices) {
        const auto first = writes.frames.size();
        stageDevice(batch, device, messages, writes);
        // Retransmissions within a claim must not target an upsert key twice.
        // Preserve the first frame and fill its raw bytes at most once.
        for (std::size_t i = first; i < writes.frames.size(); ++i) {
            auto& row = writes.frames[i];
            if (!row.get<"raw_payload_hex">().empty()) {
                writes.raw = true;
            }
            for (std::size_t j = first; j < i; ++j) {
                auto& prior = writes.frames[j];
                if (row.get<"id">() == prior.get<"id">() && row.get<"observed">() == prior.get<"observed">()) {
                    if (prior.get<"raw_payload_hex">().empty()) {
                        prior.set<"raw_payload_hex">(std::move(row).take<"raw_payload_hex">());
                    }
                    if (i + 1 != writes.frames.size()) {
                        row = std::move(writes.frames[writes.frames.size() - 1]);
                    }
                    writes.frames.resize(writes.frames.size() - 1);
                    --i;
                    break;
                }
            }
        }
    }
    if (!writes.states.empty() || !writes.frames.empty() || !writes.repairs.empty()) {
        co_await ruvia::db(context).in_transaction([&writes](ruvia::db_transaction& tx) {
            return persist(tx, writes);
        });
    }
    for (auto& row : writes.states) {
        auto& state = *devices.at(row.get<"device_id">().to_string()).state;
        state.points = std::move(row).take<"points">();
        state.anchors = std::move(row).take<"anchors">();
    }
    for (const auto& [id, device] : devices) {
        timers.schedule(batch.inputs[device.inputs.front()].deviceId, device.state->calculation);
    }
    co_return batch;
}

ruvia::task<void> TelemetryProcessor::persistSnapshotDerived(ruvia::web_worker_context&, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view digest, std::string_view deviceId, const std::vector<Input>& messages, bool replace, std::optional<std::int64_t> lowerBoundMs) {
    if (replace) {
        auto remove = transaction.repository<Frame>().delete_builder();
        remove.where((Frame::column<"connection_id">() == nodeId) && (Frame::column<"device_id">() == deviceId) && (Frame::column<"configuration_digest">() == digest) && (Frame::column<"source">() == "derived"));
        if (lowerBoundMs) {
            remove.and_where(Frame::column<"report_time">().to_expr() >= timestamp(Expr::value(*lowerBoundMs)));
        }
        (void)co_await remove.execute();
    }
    constexpr std::size_t batchSize = 128;
    for (std::size_t offset = 0; offset < messages.size(); offset += batchSize) {
        ruvia::model_array<FrameRow> rows;
        rows.resize((std::min)(batchSize, messages.size() - offset));
        for (std::size_t i = 0; i < rows.size(); ++i) {
            appendFrame(rows[i], Observation(messages[offset + i]));
        }
        auto insert = historyInsert(transaction, rows, false);
        (void)co_await insert.execute();
    }
}

common::TelemetryPort projectionPort() {
    return common::TelemetryPort{ .projectDevice = &latest::projectDevice, .projectProtocol = &latest::projectProtocol, .eraseDevice = &eraseDevice, .readLive = &latest::readLive, .subscribe = &latest::subscribe };
}
} // namespace service::telemetry
