#include "service/features/telemetry/frame/frame.processor.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <optional>
#include <stdexcept>
#include <utility>

#include <ruvia/binary_text_encoding.h>

#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device/history/history.service.h"
#include "service/utils/crypto.h"

namespace service::telemetry {
namespace {

using message::telemetry::kMediaType;
using message::telemetry::LayoutPoint;
using LayoutEntity = device::entities::TelemetryLayoutEntity;
using FrameEntity = device::entities::TelemetryFrameEntity;
using Expr = ruvia::db_expr;
using Type = ruvia::db_data_type;

RUVIA_MODEL(ReportedPoint, RUVIA_OPTIONAL_FIELD(value, ruvia::json_value, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(type, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(dataType, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(visible, bool, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(quality, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(derived, bool));
RUVIA_MODEL(Report, RUVIA_REQUIRED_FIELD(values, ruvia::model_map<ReportedPoint>), RUVIA_OPTIONAL_FIELD(function_code, ruvia::json_value, RUVIA_NULLABLE));

std::string_view text(const auto& field, std::string_view fallback = {}) {
    return field ? field->view() : fallback;
}

std::string functionCode(const Report& report) {
    const auto& code = report.get<"function_code">();
    if (!code) {
        return {};
    }
    return code->is_string() ? code->get<ruvia::model_string>().value().take_string() : std::string(code->view());
}

// Edge 用 dataType 标记 SL651 图片，直连协议用 type。
bool isMedia(const message::ParsedDeviceMessage& input, const ReportedPoint& point) {
    const auto& type = point.get<"type">();
    return text(type ? type : input.protocol == "SL651" ? point.get<"dataType">()
                                                        : type) == kMediaType;
}

// 与 describe 逐项对应；常规采集每次都命中，避免重复构造布局内容。
bool matches(const FrameLayout& layout, const message::ParsedDeviceMessage& input, std::string_view function, const Report& report) {
    const auto& values = report.get<"values">();
    if (layout.points.size() != values.size() || layout.functionCode != function || layout.protocol != input.protocol || layout.source != input.source || layout.modelId != input.modelId) {
        return false;
    }
    std::size_t ordinal = 0;
    for (const auto& [key, sample] : values) {
        const auto& point = layout.points[ordinal++];
        if (point.get<"id">().view() != key.view() || point.get<"name">().view() != text(sample.get<"name">(), key.view()) ||
            point.get<"unit">().view() != text(sample.get<"unit">()) || text(point.get<"dataType">()) != text(sample.get<"dataType">()) ||
            point.get<"visible">().value_or(true) != sample.get<"visible">().value_or(true) || point.get<"type">().has_value() != isMedia(input, sample)) {
            return false;
        }
    }
    return true;
}

FrameLayout describe(const message::ParsedDeviceMessage& input, std::string function, const Report& report) {
    FrameLayout layout{ .id = {}, .protocol = input.protocol, .source = input.source, .functionCode = std::move(function), .modelId = input.modelId, .points = {} };
    const auto& values = report.get<"values">();
    layout.points.reserve(values.size());
    for (const auto& [key, sample] : values) {
        auto& point = layout.points.emplace_back();
        point.set<"id">(key.view()).set<"name">(text(sample.get<"name">(), key.view())).set<"unit">(text(sample.get<"unit">()));
        if (isMedia(input, sample)) {
            point.set<"type">(kMediaType);
        }
        if (const auto& type = sample.get<"dataType">(); type && !type->empty()) {
            point.set<"dataType">(type->view());
        }
        if (!sample.get<"visible">().value_or(true)) {
            point.set<"visible">(false);
        }
    }
    return layout;
}

std::string contentKey(const FrameLayout& layout) {
    std::string key;
    for (const auto part : { std::string_view(layout.protocol), std::string_view(layout.source), std::string_view(layout.functionCode), std::string_view(layout.modelId) }) {
        key.append(part).push_back('\n');
    }
    key += ruvia::to_json(layout.points);
    return key;
}

} // namespace

std::string contentId(std::string_view key) {
    const auto hash = utils::sha256Hex(key);
    return hash.substr(0, 8) + '-' + hash.substr(8, 4) + "-8" + hash.substr(13, 3) + "-8" + hash.substr(17, 3) + '-' + hash.substr(20, 12);
}

LayoutPtr LayoutCache::intern(FrameLayout content) {
    auto key = contentKey(content);
    const auto [known, inserted] = contents_.try_emplace(std::move(key));
    if (inserted) {
        known->second = contentId(known->first);
        content.id = known->second;
        entries_.try_emplace(known->second, Entry{ std::make_shared<const FrameLayout>(std::move(content)) });
    }
    return entries_.at(known->second).layout;
}

LayoutPtr LayoutCache::find(std::string_view id) const {
    const auto found = entries_.find(std::string(id));
    return found == entries_.end() ? nullptr : found->second.layout;
}

bool LayoutCache::stored(const FrameLayout& layout) const {
    return entries_.at(layout.id).stored;
}

void LayoutCache::markStored(const FrameLayout& layout) {
    entries_.at(layout.id).stored = true;
}

ruvia::task<void> LayoutCache::load(ruvia::db_executor database, std::span<const std::string> ids) {
    std::vector<std::string_view> missing;
    for (const auto& id : ids) {
        if (!entries_.contains(id) && std::ranges::find(missing, id) == missing.end()) {
            missing.push_back(id);
        }
    }
    if (missing.empty()) {
        co_return;
    }
    for (auto& layout : co_await device::DeviceHistoryService::layouts(database, missing)) {
        contents_.try_emplace(contentKey(layout), layout.id);
        auto id = layout.id;
        entries_.try_emplace(std::move(id), Entry{ std::make_shared<const FrameLayout>(std::move(layout)), true });
    }
    if (std::ranges::any_of(missing, [this](std::string_view id) {
            return !find(id);
        })) {
        throw std::runtime_error("telemetry layout is missing");
    }
}

FramePtr decodeFrame(const message::ParsedDeviceMessage& input, LayoutCache& layouts, std::vector<LayoutPtr>& known) {
    const auto parsed = ruvia::parse_json<Report>(input.valuesJson);
    if (!parsed) {
        throw std::runtime_error("telemetry report is not an object with values");
    }
    const auto& report = *parsed;
    auto function = functionCode(report);
    auto hit = std::ranges::find_if(known, [&](const LayoutPtr& layout) {
        return matches(*layout, input, function, report);
    });
    if (hit == known.end()) {
        // 少数设备交替上报几种报文，保留最近用过的几份。
        constexpr std::size_t kKnownLayouts = 8;
        if (known.size() == kKnownLayouts) {
            known.erase(known.begin());
        }
        hit = known.insert(known.end(), layouts.intern(describe(input, std::move(function), report)));
    }
    auto frame = std::make_shared<Frame>();
    frame->deviceId = input.deviceId;
    frame->id = input.acquisitionId;
    frame->at = input.observedAtMs;
    frame->receivedAt = input.occurredAtMs;
    frame->layout = *hit;
    std::size_t ordinal = 0;
    for (const auto& [key, sample] : report.get<"values">()) {
        const auto& value = sample.get<"value">();
        frame->append(value ? value->view() : std::string_view("null"));
        const auto quality = sample.get<"derived">().value_or(false) ? text(sample.get<"quality">())
            : isMedia(input, sample) && frame->value(ordinal) == R"("INVALID_JPEG")"
            ? std::string_view("invalid")
            : std::string_view{};
        if (!quality.empty() && quality != frame->quality(ordinal)) {
            frame->setQuality(ordinal, quality);
        }
        ++ordinal;
    }
    return frame;
}

void HistoryBatch::require(const LayoutPtr& layout) {
    if (!layouts_.stored(*layout) && std::ranges::find(newLayouts_, layout) == newLayouts_.end()) {
        newLayouts_.push_back(layout);
    }
}

void HistoryBatch::add(const Frame& frame, const std::vector<std::vector<std::uint8_t>>& rawPayloads, Kind kind) {
    backfillOnly_ &= kind == Kind::Backfill;
    auto& row = frames_.emplace_back();
    row.set<"device_id">(ruvia::uuid{ frame.deviceId }).set<"observed">(frame.at).set<"id">(ruvia::uuid{ frame.id }).set<"layout_id">(ruvia::uuid{ frame.layout->id }).set<"received">(frame.receivedAt).set<"backfill">(kind == Kind::Backfill).set<"replayable">(kind == Kind::Replayable).set<"readings">(ruvia::json_value::parse(frame.valuesJson()).value());
    if (auto quality = frame.qualityMap(); !quality.empty()) {
        row.set<"quality">(std::move(quality));
    }
    if (!rawPayloads.empty()) {
        auto& encoded = row.ensure<"raw_payloads">();
        encoded.reserve(rawPayloads.size());
        for (const auto& payload : rawPayloads) {
            encoded.emplace_back(ruvia::encode_upper_hex(std::as_bytes(std::span(payload))));
        }
    }
}

void HistoryBatch::insertLayouts(ruvia::db_write_query_builder<LayoutEntity>& insert) const {
    ruvia::model_array<persistence::LayoutRow> rows;
    rows.reserve(newLayouts_.size());
    for (const auto& layout : newLayouts_) {
        auto& row = rows.emplace_back();
        row.set<"id">(ruvia::uuid{ layout->id }).set<"protocol">(layout->protocol).set<"source">(layout->source).set<"points">(layout->points.clone());
        if (!layout->functionCode.empty()) {
            row.set<"function_code">(layout->functionCode);
        }
        if (!layout->modelId.empty()) {
            row.set<"model_id">(ruvia::uuid{ layout->modelId });
        }
    }
    const ruvia::pg_source_column columns[]{ { "id", { Type::uuid } }, { "protocol", { Type::text } }, { "source", { Type::text } }, { "function_code", { Type::text } }, { "model_id", { Type::uuid } }, { "points", { Type::jsonb } } };
    ruvia::pg_query source;
    // 多个 Worker 可能按相反次序首次遇到同一组布局。按主键顺序插入，避免唯一索引互等。
    source.select(Expr::star("batch")).from_function(persistence::records(rows), "batch", { .columns_ = columns }).order_by(Expr::table_column("batch", "id"));
    insert.insert_from({ "id", "protocol", "source", "function_code", "model_id", "points" }, source.query()).on_conflict({ .do_nothing_ = true });
}

void HistoryBatch::insertFrames(ruvia::db_write_query_builder<FrameEntity>& insert) const {
    const ruvia::pg_source_column columns[]{ { "device_id", { Type::uuid } }, { "observed", { Type::big_int } }, { "id", { Type::uuid } }, { "layout_id", { Type::uuid } }, { "received", { Type::big_int } }, { "backfill", { Type::boolean } }, { "replayable", { Type::boolean } }, { "readings", { Type::jsonb } }, { "quality", { Type::jsonb } }, { "raw_payloads", { Type::jsonb } } };
    ruvia::pg_query source;
    source.select({ Expr::column("device_id"), persistence::timestamp(Expr::column("observed")), Expr::column("id"), Expr::column("layout_id"), persistence::timestamp(Expr::column("received")), Expr::column("backfill"), Expr::column("replayable"), Expr::column("readings"), Expr::column("quality"), Expr::column("raw_payloads") }).from_function(persistence::records(frames_), "batch", { .columns_ = columns });
    insert.insert_from({ "device_id", "report_time", "id", "layout_id", "received_at", "backfill", "replayable", "readings", "quality", "raw_payloads" }, source.query());
}

void HistoryBatch::append(const ruvia::db_executor& database, ruvia::db_pipeline& pipeline, bool replay) const {
    if (!newLayouts_.empty()) {
        auto insert = database.repository<LayoutEntity>().insert_builder();
        insertLayouts(insert);
        pipeline.execute(insert.query());
    }
    if (!frames_.empty()) {
        auto insert = database.repository<FrameEntity>().insert_builder();
        insertFrames(insert);
        if (replay || backfillOnly_) {
            const std::array<ruvia::borrowed_text, 3> key{ "device_id", "report_time", "id" };
            insert.on_conflict({ .conflict_target_ = key, .do_nothing_ = true });
        }
        pipeline.execute(insert.query());
    }
}

void HistoryBatch::committed() {
    for (const auto& layout : newLayouts_) {
        layouts_.markStored(*layout);
    }
}

} // namespace service::telemetry
