#include "service/features/open_access/event_publisher.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>

#include "service/common/access/realtime.types.h"
#include "service/common/database/expression.h"
#include "service/features/telemetry/frame/frame.processor.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"

namespace service::access::event {
namespace {

RUVIA_MODEL(Payload, RUVIA_REQUIRED_FIELD(device_code, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, message::access::ReportedImage));

// 首个有值的图片点位；没有则按普通数据上报。
std::optional<std::size_t> reportedImage(const message::telemetry::Frame& frame) {
    for (std::size_t ordinal = 0; ordinal < frame.size(); ++ordinal) {
        if (message::telemetry::isMedia(frame.layout->points[ordinal]) && frame.value(ordinal) != "null") {
            return ordinal;
        }
    }
    return std::nullopt;
}

} // namespace

std::optional<ruvia::uuid> ReportBatch::add(const message::telemetry::Frame& frame, std::string_view deviceCode, const delivery::BoundDevices& devices, std::int64_t now) {
    const auto bound = devices.find(frame.deviceId);
    if (bound == devices.end() || (bound->second.dataUntil <= now && bound->second.imageUntil <= now)) {
        return std::nullopt;
    }
    const auto image = reportedImage(frame);
    if ((image ? bound->second.imageUntil : bound->second.dataUntil) <= now) {
        return std::nullopt;
    }
    Payload payload;
    payload.set<"device_code">(deviceCode);
    if (image) {
        const auto& point = frame.layout->points[*image];
        message::access::ReportedImage data;
        data.set<"id">(point.get<"id">().view()).set<"name">(point.get<"name">().view()).set<"data">(ruvia::json_value::parse(frame.value(*image)).value());
        payload.set<"data">(std::move(data));
    }
    // 采集 ID 来自设备，不能直接用作全局 Outbox 主键。重投同一设备的同一采集仍使用同一事件 ID。
    const ruvia::uuid id{ telemetry::contentId(frame.deviceId + ':' + frame.id) };
    rows_.emplace_back().set<"id">(id).set<"device">(frame.deviceId).set<"event">(image ? "device.image.reported" : "device.data.reported").set<"at">(frame.at).set<"payload">(ruvia::json_value(payload));
    return id;
}

void ReportBatch::append(ruvia::db_executor database, ruvia::db_pipeline& pipeline) const {
    namespace sql = common::database;
    using Expr = ruvia::db_expr;
    using Type = ruvia::db_data_type;
    const ruvia::pg_source_column columns[]{ { "id", { Type::uuid } }, { "device", { Type::text } }, { "event", { Type::text } }, { "at", { Type::big_int } }, { "payload", { Type::jsonb } } };
    ruvia::pg_query source;
    source.select({ Expr::column("id"), Expr::column("event"), sql::text("telemetry"), Expr::column("device"), sql::text("reported"), sql::integer(1), Expr::column("payload"), telemetry::persistence::timestamp(Expr::column("at")) }).from_function(telemetry::persistence::records(rows_), "batch", { .columns_ = columns });
    auto insert = database.repository<system::entities::OutboxEventEntity>().insert_builder();
    insert.insert_from({ "id", "event_type", "aggregate_type", "aggregate_id", "action", "schema_version", "payload", "occurred_at" }, source.query()).on_conflict(ruvia::db_do_nothing{});
    pipeline.execute(insert.query());
}

} // namespace service::access::event
