#include "service/features/telemetry/frame/frame.processor.h"

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <stdexcept>
#include <unordered_set>
#include <utility>

#include "service/entities/telemetry.entity.h"
#include "service/modules/device/history/history.service.h"
#include "service/utils/crypto.h"

namespace service::telemetry {
namespace {

using message::telemetry::kMediaType;
using LayoutEntity = service::entities::TelemetryLayoutEntity;
using Expr = ruvia::db_expr;
using Type = ruvia::db_data_type;

using message::ReportedPoint;
using Report = message::PointReport;

std::string_view text(const auto& field, std::string_view fallback = {}) {
    return field ? field->view() : fallback;
}

std::string functionCode(const Report& report) {
    const auto& code = report.get<"function_code">();
    if (!code) {
        return {};
    }
    return code->is_string() ? code->get<std::string>().value() : std::string(code->view());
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
    content.id = contentId(contentKey(content));
    return remember(std::move(content), false);
}

LayoutPtr LayoutCache::remember(FrameLayout content, bool stored) {
    // 读库期间，同一个布局也可能已由另一个本地批次登记。
    if (const auto found = entries_.find(content.id); found != entries_.end()) {
        if (auto existing = found->second.layout.lock()) {
            found->second.stored |= stored;
            return existing;
        }
    }
    if (!--untilSweep_) {
        std::erase_if(entries_, [](const auto& item) {
            return item.second.layout.expired();
        });
        untilSweep_ = (std::max)(entries_.size() / 2, kRecentLimit);
    }
    auto layout = std::make_shared<const FrameLayout>(std::move(content));
    entries_.insert_or_assign(layout->id, Entry{ layout, stored });
    auto bytes = sizeof(FrameLayout) + layout->id.size() + layout->protocol.size() + layout->source.size() + layout->functionCode.size() + layout->modelId.size();
    for (const auto& point : layout->points) {
        bytes += sizeof(point) + point.get<"id">().view().size() + point.get<"name">().view().size() + point.get<"unit">().view().size() + text(point.get<"type">()).size() + text(point.get<"dataType">()).size();
    }
    if (bytes <= kRecentBytes) {
        while (recent_.size() >= kRecentLimit || recentBytes_ + bytes > kRecentBytes) {
            recentBytes_ -= recent_.front().bytes;
            recent_.pop_front();
        }
        recent_.push_back({ layout, bytes });
        recentBytes_ += bytes;
    }
    return layout;
}

LayoutPtr LayoutCache::find(std::string_view id) const {
    const auto found = entries_.find(id);
    return found == entries_.end() ? nullptr : found->second.layout.lock();
}

bool LayoutCache::stored(const FrameLayout& layout) const {
    return entries_.at(layout.id).stored;
}

void LayoutCache::markStored(const FrameLayout& layout) {
    entries_.at(layout.id).stored = true;
}

ruvia::task<std::vector<LayoutPtr>> LayoutCache::load(ruvia::db_executor database, std::span<const std::string> ids) {
    std::vector<std::string_view> views;
    views.reserve(ids.size());
    for (const auto& id : ids) {
        views.emplace_back(id);
    }
    co_return co_await load(database, std::span<const std::string_view>(views));
}

ruvia::task<std::vector<LayoutPtr>> LayoutCache::load(ruvia::db_executor database, std::span<const std::string_view> ids) {
    std::vector<LayoutPtr> pinned;
    std::vector<std::string> missingOwned;
    std::unordered_set<std::string_view> seen;
    for (const auto id : ids) {
        if (!seen.insert(id).second) {
            continue;
        }
        if (auto layout = find(id)) {
            pinned.push_back(std::move(layout));
        } else {
            missingOwned.emplace_back(id);
        }
    }
    if (!missingOwned.empty()) {
        std::vector<std::string_view> missing;
        missing.reserve(missingOwned.size());
        for (const auto& id : missingOwned) {
            missing.emplace_back(id);
        }
        for (auto& layout : co_await device::DeviceHistoryService::layouts(database, missing)) {
            pinned.push_back(remember(std::move(layout), true));
        }
        if (pinned.size() != seen.size()) {
            throw std::runtime_error("telemetry layout is missing");
        }
    }
    co_return pinned;
}

FramePtr decodeFrame(const message::ParsedDeviceMessage& input, LayoutCache& layouts, std::vector<LayoutPtr>& known) {
    const auto& report = *input.report;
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
    frame->reserve(report.get<"values">().size());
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

void persistence::Column::separate() {
    if (data_.size() > 1) {
        data_.push_back(',');
    }
}

void persistence::Column::number(std::int64_t value) {
    separate();
    char digits[21];
    const auto end = std::to_chars(digits, digits + sizeof(digits), value).ptr;
    data_.append(digits, end);
}

void persistence::Column::null() {
    separate();
    data_ += "NULL";
}

void persistence::Column::text(std::string_view value) {
    separate();
    data_.push_back('"');
    for (auto pos = value.find_first_of("\\\""); pos != std::string_view::npos; pos = value.find_first_of("\\\"")) {
        data_.append(value.substr(0, pos));
        data_.push_back('\\');
        data_.push_back(value[pos]);
        value.remove_prefix(pos + 1);
    }
    data_.append(value);
    data_.push_back('"');
}

std::string persistence::Column::finish() {
    data_.push_back('}');
    return std::move(data_);
}

void HistoryBatch::add(const Frame& frame, const message::ParsedDeviceMessage& input, Kind kind) {
    ++count_;
    backfillOnly_ &= kind == Kind::Backfill;
    devices_.text(frame.deviceId);
    observed_.number(frame.at);
    ids_.text(frame.id);
    layoutsIds_.text(frame.layout->id);
    received_.number(frame.receivedAt);
    backfills_.number(kind == Kind::Backfill);
    replayable_.number(kind == Kind::Replayable);
    readings_.text(frame.valuesJson());
    if (const auto quality = frame.qualityMap(); !quality.empty()) {
        quality_.text(ruvia::to_json(quality));
    } else {
        quality_.null();
    }

    firstParts_.number(parts_ + 1);
    if (const auto& packet = input.packetScope) {
        packetIds_.text(packet->id);
        if (packets_.try_emplace(packet->id, &input).second) {
            packetBytes_ += input.rawPayloads.front()->size();
        }
    } else {
        packetIds_.null();
        for (const auto& payload : input.rawPayloads) {
            offsets_.number(static_cast<std::int64_t>(raw_.size()) + 1);
            const auto bytes = std::as_bytes(std::span(*payload));
            raw_.insert(raw_.end(), bytes.begin(), bytes.end());
            ++parts_;
        }
    }
    lastParts_.number(parts_);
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
    insert.insert_from({ "id", "protocol", "source", "function_code", "model_id", "points" }, source.query()).on_conflict(ruvia::db_do_nothing{});
}

void HistoryBatch::append(const ruvia::db_executor& database, ruvia::db_pipeline& pipeline, bool replay) {
    if (!packets_.empty()) {
        persistence::Column ids, scopes, positions, lengths;
        std::vector<std::byte> shared;
        shared.reserve(packetBytes_);
        for (const auto& [id, input] : packets_) {
            const auto bytes = std::as_bytes(std::span(*input->rawPayloads.front()));
            ids.text(id);
            scopes.text(ruvia::to_json(input->packetScope->devices));
            positions.number(static_cast<std::int64_t>(shared.size()) + 1);
            lengths.number(static_cast<std::int64_t>(bytes.size()));
            shared.insert(shared.end(), bytes.begin(), bytes.end());
        }
        pipeline.execute(persistence::kInsertPackets, ids.finish(), scopes.finish(), positions.finish(), lengths.finish(), std::move(shared));
    }
    if (hasNewLayouts()) {
        auto insert = database.repository<LayoutEntity>().insert_builder();
        insertLayouts(insert);
        pipeline.execute(insert.query());
    }
    if (count_) {
        offsets_.number(static_cast<std::int64_t>(raw_.size()) + 1);
        const std::string_view statement = replay || backfillOnly_ ? std::string_view(persistence::kReplayFrames) : persistence::kInsertFrames;
        pipeline.execute(statement, devices_.finish(), observed_.finish(), ids_.finish(), layoutsIds_.finish(), received_.finish(), backfills_.finish(), replayable_.finish(), readings_.finish(), quality_.finish(), packetIds_.finish(), firstParts_.finish(), lastParts_.finish(), offsets_.finish(), std::move(raw_));
    }
}

void HistoryBatch::committed() {
    for (const auto& layout : newLayouts_) {
        layouts_.markStored(*layout);
    }
}

} // namespace service::telemetry
