#include "service/features/telemetry/latest/latest.processor.h"

#include <stdexcept>

#include <ruvia/db_installer.h>
#include <ruvia/decimal_text.h>
#include <ruvia/entity_interop.h>
#include <ruvia/model_json.h>

#include "service/common/telemetry/latest.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/infra/redis/startup_barrier.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/protocol/protocol.tables.entity.h"

namespace service::telemetry::latest {

namespace {
RUVIA_MODEL(DeviceState, RUVIA_REQUIRED_FIELD(state, ruvia::model_string), RUVIA_REQUIRED_FIELD(reason, ruvia::model_string), RUVIA_OPTIONAL_FIELD(lastReportAt, std::int64_t, RUVIA_NULLABLE, RUVIA_EMIT_NULL), RUVIA_OPTIONAL_FIELD(onlineUntil, std::int64_t, RUVIA_NULLABLE, RUVIA_EMIT_NULL), RUVIA_OPTIONAL_FIELD(updatedAt, std::int64_t, RUVIA_NULLABLE, RUVIA_EMIT_NULL));

using message::telemetry::LatestPoint;
RUVIA_MODEL(PointUpdate, RUVIA_REQUIRED_FIELD(point, LatestPoint), RUVIA_OPTIONAL_FIELD(derived, bool), RUVIA_OPTIONAL_FIELD(valueText, ruvia::model_string));
RUVIA_MODEL(PointUpdates, RUVIA_REQUIRED_FIELD(values, ruvia::model_map<PointUpdate>));

std::string metadataJson(const persistence::PointMetadata& row, std::string_view existing) {
    auto point = ruvia::from_entity<LatestPoint>(row);
    point.set<"scale">(1.0);
    if (!existing.empty()) {
        auto previous = ruvia::parse_json<LatestPoint>(existing).value();
        const auto retain = [&]<ruvia::fixed_string Field>() {
            if (previous.is_null<Field>()) {
                point.set_null<Field>();
            } else if (auto value = std::move(previous).take<Field>()) {
                point.set<Field>(std::move(*value));
            }
        };
        retain.operator()<"value">();
        retain.operator()<"observedAt">();
        retain.operator()<"updatedAt">();
        retain.operator()<"sequence">();
        retain.operator()<"source">();
        const auto& type = point.get<"dataType">();
        if (type && type->view() == "BOOL" && point.get<"value">()) {
            const auto value = message::telemetry::latestPointText(point);
            if (value.view() == "0" || value.view() == "1") {
                point.set<"value">(ruvia::json_value::parse(ruvia::to_json(value)).value());
            }
        }
    }
    return ruvia::to_json(point);
}

} // namespace

std::string pointUpdatesJson(std::string_view valuesJson) {
    auto report = ruvia::parse_json<message::telemetry::ReportedValues>(valuesJson).value();
    PointUpdates result;
    auto& updates = result.ensure<"values">();
    auto& values = report.ensure<"values">();
    updates.reserve(values.size());
    for (auto& entry : values) {
        auto& sample = entry.value_;
        auto& update = updates.insert_or_assign(entry.key_.view(), PointUpdate{});
        auto& point = update.ensure<"point">();
        if (auto name = std::move(sample).take<"name">()) {
            point.set<"name">(std::move(*name));
        }
        if (auto type = std::move(sample).take<"dataType">()) {
            point.set<"dataType">(std::move(*type));
        }
        if (auto unit = std::move(sample).take<"unit">()) {
            point.set<"unit">(std::move(*unit));
        }
        point.set<"visible">(sample.get<"visible">().value_or(true))
            .set<"quality">(std::move(sample).take<"quality">().value_or(ruvia::model_string("good")));
        const bool derived = sample.get<"derived">().value_or(false);
        if (derived) {
            update.set<"derived">(true);
        }
        // cjson 会把所有 JSON 数字转换成 double；显示文本必须在进入 Lua 前确定。
        if (auto value = std::move(sample).take<"value">()) {
            auto text = std::move(sample).take<"value_text">();
            if (derived && text) {
                update.set<"valueText">(std::move(*text));
            }
            if (value->is_number() || value->is_object() || value->is_array()) {
                if (!update.get<"valueText">()) {
                    update.set<"valueText">(value->view());
                }
            } else {
                point.set<"value">(std::move(*value));
            }
        }
    }
    return ruvia::to_json(result);
}

std::string stateJson(std::string_view state, std::string_view reason, std::string_view lastReport, std::string_view onlineUntil, std::string_view updatedAt) {
    DeviceState result;
    result.set<"state">(state).set<"reason">(reason);
    if (!lastReport.empty()) {
        result.set<"lastReportAt">(ruvia::parse_integer<std::int64_t>(lastReport).value());
    }
    if (!onlineUntil.empty()) {
        result.set<"onlineUntil">(ruvia::parse_integer<std::int64_t>(onlineUntil).value());
    }
    if (!updatedAt.empty()) {
        result.set<"updatedAt">(ruvia::parse_integer<std::int64_t>(updatedAt).value());
    }
    return ruvia::to_json(result);
}

namespace detail {

void selectPointMetadata(ruvia::db_query_builder<persistence::DeviceLatestValueEntity>& pointsBuilder, const ruvia::db_predicate& selected) {
    using Type = ruvia::db_data_type;
    // Display order is metadata only: native arrays retain their acquisition order.
    const auto pointPosition = [](const ruvia::db_expr& config, const ruvia::db_expr& id) {
        ruvia::pg_query positions;
        const std::array<ruvia::pg_source_column, 2> columns{ { { .name_ = "id" }, { .name_ = "position" } } };
        const auto order = ruvia::pg_expr::json_get(config, "pointOrder");
        const auto array = ruvia::db_expr::case_when({ { ruvia::db_expr::call("jsonb_typeof", { order }) == "array", order } }, (ruvia::db_expr::value("[]")).cast(Type::jsonb));
        positions.select({ (ruvia::db_expr::min)(ruvia::db_expr::table_column("display_order", "position")) })
            .from_function(ruvia::db_expr::call("jsonb_array_elements_text", { array }), "display_order", { .with_ordinality_ = true, .columns_ = columns })
            .where(ruvia::db_expr::table_column("display_order", "id") == id);
        return ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(positions.query()), (ruvia::db_expr::value(2147483647)).cast(Type::big_int) });
    };
    const auto configuredProtocol = [&](std::string_view protocol, std::string_view arrayKey, int order) {
        ruvia::pg_query query;
        query.from(service::device::entities::DeviceEntity::table_name(), "d")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceModelEntity::table_name(), "p", service::device::entities::DeviceModelEntity::column<"device_id">("p") == service::device::entities::DeviceEntity::column<"id">("d"))
            .and_where(service::device::entities::DeviceModelEntity::column<"protocol">("p").to_expr() == ruvia::db_expr::value(protocol))
            .and_where(service::device::entities::DeviceEntity::column<"deleted_at">("d").is_null())
            .and_where(selected);
        const auto entries = ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(service::device::entities::DeviceModelEntity::column<"config">("p").to_expr(), arrayKey), (ruvia::db_expr::value("[]")).cast(Type::jsonb) }) });
        std::vector<ruvia::db_selection> columns{ service::device::entities::DeviceEntity::column<"id">("d").to_expr(),
                                                  ruvia::pg_expr::json_get_text(service::device::entities::DeviceEntity::column<"protocol_params">("d").to_expr(), "device_code"),
                                                  service::device::entities::DeviceModelEntity::column<"protocol">("p").to_expr(),
                                                  ruvia::db_expr::column("element"),
                                                  (ruvia::db_expr::value(order)).cast(Type::integer) };
        if (protocol == "SL651" && arrayKey == "funcs") {

            const std::array<ruvia::pg_source_column, 2> sourceColumns1{ { { .name_ = "function" }, { .name_ = "function_position" } } };
            query.join_function(ruvia::pg_join_type::cross, entries, "functions", {}, { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns1 });
            const auto fieldArray = [&](std::string_view key) {
                return ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::column("function"), key), (ruvia::db_expr::value("[]")).cast(Type::jsonb) });
            };

            const std::array<ruvia::pg_source_column, 2> sourceColumns2{ { { .name_ = "element" }, { .name_ = "element_position" } } };
            query.join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::pg_expr::json_concat(fieldArray("elements"), fieldArray("responseElements")) }), "elements", {}, { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns2 });
            columns.push_back(ruvia::db_expr::column("function_position"));
            columns.push_back(ruvia::db_expr::column("element_position"));
        } else {

            const std::array<ruvia::pg_source_column, 2> sourceColumns3{ { { .name_ = "element" }, { .name_ = "position" } } };
            query.join_function(ruvia::pg_join_type::cross, entries, "entry", {}, { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns3 });
            columns.push_back(ruvia::db_expr::column("position"));
            columns.push_back((ruvia::db_expr::value(0)).cast(Type::big_int));
        }
        const auto element = ruvia::db_expr::column("element");
        const auto configuration = service::device::entities::DeviceModelEntity::column<"config">("p").to_expr();
        const auto visibility = ruvia::pg_expr::binary(ruvia::pg_expr::json_get(configuration, "pointVisibility"), ruvia::pg_binary_operator::json_get, ruvia::pg_expr::json_get_text(element, "id"));
        auto writable = ruvia::db_expr::value(false);
        if (arrayKey != "derivedPoints") {
            if (protocol == "SL651") {
                const auto inputCount = ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::column("function"), "elements"), (ruvia::db_expr::value("[]")).cast(Type::jsonb) }) });
                writable = (ruvia::pg_expr::json_get_text(ruvia::db_expr::column("function"), "dir") == "DOWN") && (ruvia::db_expr::column("element_position") <= inputCount) && (ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "encode"), ruvia::db_expr::value("") }) != "JPEG");
            } else {
                writable = ruvia::db_expr::binary(ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "writable"), ruvia::db_expr::value("false") }) }), ruvia::db_binary_operator::in, ruvia::db_expr::list({ ruvia::db_expr::value("true"), ruvia::db_expr::value("t"), ruvia::db_expr::value("1") }));
            }
        }
        if (arrayKey == "derivedPoints") {
            const auto type = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "dataType"), ruvia::db_expr::case_when({ { ruvia::pg_expr::json_get_text(element, "valueType") == "boolean", ruvia::db_expr::value("BOOL") } }, ruvia::db_expr::value("FLOAT64")) });
            columns[3] = ruvia::pg_expr::json_concat(element, ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("dataType")).cast(Type::text), type }));
        }
        columns[3] = ruvia::pg_expr::json_concat(columns[3].expression_, ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("visible")).cast(Type::text), ruvia::db_expr::coalesce({ visibility, ruvia::pg_expr::json_get(element, "visible"), (ruvia::db_expr::value("true")).cast(Type::jsonb) }), (ruvia::db_expr::value("access")).cast(Type::text), ruvia::db_expr::case_when({ { writable, ruvia::db_expr::value("rw") } }, ruvia::db_expr::value("ro")) }));
        const auto rowId = ruvia::pg_expr::json_get_text(protocol == "SL651" && arrayKey == "funcs" ? ruvia::db_expr::column("function") : element, "id");
        columns.push_back((ruvia::db_expr::value(protocol == "Modbus" ? 1 : protocol == "S7" ? 2
                                                     : protocol == "SL651"                   ? 3
                                                                                             : 4))
                              .cast(Type::integer));
        columns.push_back(pointPosition(configuration, rowId));
        query.select(columns);
        return query;
    };
    auto configured = configuredProtocol("Modbus", "registers", 1);
    for (const auto protocol : { "Modbus", "S7", "SL651", "MC", "FINS", "DLT645", "MQTT" }) {
        configured.combine(ruvia::db_set_operation::union_all, configuredProtocol(protocol, "derivedPoints", 5));
    }
    for (const auto protocol : { "MC", "FINS", "DLT645", "MQTT" }) {
        configured.combine(ruvia::db_set_operation::union_all, configuredProtocol(protocol, "points", 4));
    }
    const auto s7 = configuredProtocol("S7", "areas", 2);
    const auto sl651 = configuredProtocol("SL651", "funcs", 3);
    configured.combine(ruvia::db_set_operation::union_all, s7).combine(ruvia::db_set_operation::union_all, sl651);
    // Physical IO, IO-model derived points, and device-level cross-source points
    // belong to the same realtime device projection.
    const auto configuredExternalIo = [&](int sourceKind) {
        const bool derived = sourceKind != 0;
        using Device = service::device::entities::DeviceEntity;
        using Source = service::device::entities::ExternalIoSourceEntity;
        using Binding = service::device::entities::ExternalIoBindingEntity;
        using Model = service::protocol::entities::ProtocolConfigEntity;
        ruvia::pg_query query;
        query.from(Device::table_name(), "d")
            .join(ruvia::db_join_type::inner, Source::table_name(), "s", Source::column<"device_id">("s") == Device::column<"id">("d"))
            .and_where(Device::column<"deleted_at">("d").is_null())
            .and_where(selected);
        auto config = Source::column<"derived_config">("s").to_expr();
        if (sourceKind != 2) {
            query.join(ruvia::db_join_type::inner, Model::table_name(), "p", Model::column<"id">("p") == Source::column<"protocol_config_id">("s"));
            config = Model::column<"config">("p").to_expr();
        }
        const auto entries = ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(config, derived ? "derivedPoints" : "points"), (ruvia::db_expr::value("[]")).cast(Type::jsonb) }) });
        const std::array<ruvia::pg_source_column, 2> entryColumns{ { { .name_ = "element" }, { .name_ = "position" } } };
        query.join_function(ruvia::pg_join_type::cross, entries, "entry", {}, { .lateral_ = true, .with_ordinality_ = true, .columns_ = entryColumns });
        const auto element = ruvia::db_expr::table_column("entry", "element");
        const auto elementId = ruvia::pg_expr::json_get_text(element, "id");
        auto writable = ruvia::db_expr::value(false);
        if (!derived) {
            query.join(ruvia::db_join_type::inner, Binding::table_name(), "b", Binding::column<"device_id">("b") == Source::column<"device_id">("s") && (Binding::column<"point_id">("b").to_expr()).cast(Type::text) == elementId);
            writable = Binding::column<"kind">("b").to_expr() == "DO";
        }
        const auto kind = ruvia::pg_expr::json_get_text(element, "kind");
        const auto currentUnit = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(element, "unit"), ruvia::db_expr::value("")), ruvia::db_expr::value("uA") });
        const auto currentType = ruvia::db_expr::case_when({ { currentUnit == "mA", ruvia::db_expr::value("DOUBLE") } }, ruvia::db_expr::value("INT64"));
        const auto metadata = ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("visible")).cast(Type::text), ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(element, "visible"), (ruvia::db_expr::value("true")).cast(Type::jsonb) }), (ruvia::db_expr::value("access")).cast(Type::text), ruvia::db_expr::case_when({ { writable, ruvia::db_expr::value("rw") } }, ruvia::db_expr::value("ro")), (ruvia::db_expr::value("unit")).cast(Type::text), derived ? ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "unit"), ruvia::db_expr::value("") }) : ruvia::db_expr::case_when({ { kind == "AI", currentUnit } }, ruvia::db_expr::value("")), (ruvia::db_expr::value("dataType")).cast(Type::text), derived ? ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "dataType"), ruvia::db_expr::case_when({ { ruvia::pg_expr::json_get_text(element, "valueType") == "boolean", ruvia::db_expr::value("BOOL") } }, ruvia::db_expr::value("FLOAT64")) }) : ruvia::db_expr::case_when({ { kind == "AI", currentType } }, ruvia::db_expr::value("BOOL")) });
        query.select({ Device::column<"id">("d").to_expr(), ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("d").to_expr(), "device_code"), (ruvia::db_expr::value("ExternalIO")).cast(Type::text), ruvia::pg_expr::json_concat(element, metadata), (ruvia::db_expr::value(6 + sourceKind)).cast(Type::integer), ruvia::db_expr::table_column("entry", "position"), (ruvia::db_expr::value(0)).cast(Type::big_int), (ruvia::db_expr::value(sourceKind == 2 ? 8 : 6)).cast(Type::integer), pointPosition(config, elementId) });
        return query;
    };
    configured.combine(ruvia::db_set_operation::union_all, configuredExternalIo(0))
        .combine(ruvia::db_set_operation::union_all, configuredExternalIo(1))
        .combine(ruvia::db_set_operation::union_all, configuredExternalIo(2));
    ruvia::db_query numbered;

    const std::array<ruvia::db_expr, 1> windowPartition4{ { ruvia::db_expr::table_column("configured", "device_id") } };
    const std::array<ruvia::db_order_term, 5> windowOrder5{ { { ruvia::db_expr::table_column("configured", "source_order") }, { ruvia::db_expr::table_column("configured", "point_order") }, { ruvia::db_expr::table_column("configured", "protocol_order") }, { ruvia::db_expr::table_column("configured", "function_order") }, { ruvia::db_expr::table_column("configured", "element_order") } } };
    const ruvia::db_window_options order{
        .partition_by_ = windowPartition4,
        .order_by_ = windowOrder5
    };
    numbered.select({ ruvia::db_expr::star("configured"), ((ruvia::db_expr::call("row_number")).over(order) - 1).as("sort_order") }).from("configured");
    const auto elementText = [&](std::string_view key) {
        return ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("numbered", "element"), key);
    };
    const auto defaultText = [&](std::string_view key, std::string_view fallback) {
        return ruvia::db_expr::coalesce({ elementText(key), ruvia::db_expr::value(fallback) });
    };
    const auto pointValue = ruvia::pg_expr::json_get_text(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">("point").to_expr(), "value");
    const auto displayValue = ruvia::db_expr::case_when({ { ruvia::db_expr::call("jsonb_typeof", { ruvia::pg_expr::json_get(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">("point").to_expr(), "value") }) == "boolean", ruvia::db_expr::case_when({ { (pointValue).cast(Type::boolean), ruvia::db_expr::value("1") } }, ruvia::db_expr::value("0")) } }, ruvia::db_expr::coalesce({ pointValue, ruvia::db_expr::value("-") }));
    const auto observedAt = (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, (service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"observed_at">("point").to_expr())) * 1000).cast(Type::big_int);
    const auto decimals = ruvia::db_expr::coalesce({ elementText("decimals"), elementText("digits") });
    const auto numericDecimals = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ decimals, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), (decimals).cast(Type::big_int) } }), ruvia::db_expr::value(-1) });
    const auto missing = service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"observed_at">("point").is_null();
    const auto storedPoint = service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">("point").to_expr();
    const auto observedUnit = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(storedPoint, "unit"), defaultText("unit", "") });
    const std::array<ruvia::borrowed_text, 9> sourceColumns6{ { "device_id", "device_code", "protocol", "element", "protocol_order", "function_order", "element_order", "source_order", "point_order" } };
    using Latest = persistence::DeviceLatestValueEntity;
    pointsBuilder.with("configured", configured.query(), { .columns_ = sourceColumns6 })
        .with("numbered", numbered)
        .select({
            { "device_id", ruvia::db_expr::table_column("numbered", "device_id").cast(Type::text) },
            { "id", defaultText("id", "") },
            { "name", elementText("name") },
            { "value", ruvia::db_expr::call("to_jsonb", { displayValue }).cast(Type::text) },
            { "access", defaultText("access", "ro") },
            { "dataType", defaultText("dataType", "") },
            { "unit", observedUnit },
            { "visible", defaultText("visible", "true").cast(Type::boolean) },
            { "quality", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(storedPoint, "quality"), ruvia::db_expr::value("missing") }) },
            { "decimals", numericDecimals },
            { "group", defaultText("group", "") },
            { "encode", defaultText("encode", "") },
            { "sort", ruvia::db_expr::table_column("numbered", "sort_order") },
            { "protocol", ruvia::db_expr::table_column("numbered", "protocol") },
            { "observedAt", observedAt },
            { "sequence", Latest::column<"sequence">("point").to_expr() },
            { "updatedAt", (ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp()) * 1000).cast(Type::big_int) },
            { "source", ruvia::db_expr::case_when({ { missing, ruvia::db_expr::value("empty").cast(Type::text) } }, ruvia::db_expr::value("database").cast(Type::text)) },
        })
        .from_cte("numbered")
        .template join<Latest>(ruvia::db_join_type::left, "point", Latest::column<"device_id">("point").to_expr() == ruvia::db_expr::table_column("numbered", "device_id") && Latest::column<"element_id">("point").to_expr() == elementText("id"))
        .add_order_by(ruvia::db_expr::table_column("numbered", "device_id"))
        .add_order_by(ruvia::db_expr::table_column("numbered", "protocol_order"))
        .add_order_by(ruvia::db_expr::table_column("numbered", "function_order"))
        .add_order_by(ruvia::db_expr::table_column("numbered", "element_order"));
}

ruvia::task<void> refreshPointMetadata(const ruvia::redis_executor& redis, std::span<const persistence::PointMetadata* const> rows) {
    struct Pending {
        const persistence::PointMetadata* row;
        std::string previous;
        std::string next;
    };

    auto reads = redis.pipeline();
    for (const auto* row : rows) {
        reads.hget(message::telemetry::latestKey(row->get<"device_id">()), row->get<"id">());
    }
    auto existing = co_await std::move(reads).exec_each<std::optional<std::string>>();
    std::vector<Pending> pending;
    pending.reserve(rows.size());
    for (std::size_t i = 0; i < rows.size(); ++i) {
        pending.push_back({ rows[i], std::move(existing[i]).value_or(std::string{}), {} });
    }
    static const ruvia::redis_script script{ persistence::kRefreshElementMetadataScript };
    // 只重新合并 CAS 明确返回了并发新值的点；失败、超时不重放。
    for (int attempt = 0; !pending.empty(); ++attempt) {
        if (attempt == 4) {
            throw std::runtime_error("latest point metadata changed concurrently");
        }
        for (auto& item : pending) {
            item.next = metadataJson(*item.row, item.previous);
        }
        auto replies = co_await service::infra::redis::evalShaPipeline(redis, script, "project latest elements", pending.size(), [&](auto& batch, std::string_view sha, std::size_t index) {
            const auto& item = pending[index];
            const auto key = message::telemetry::latestKey(item.row->get<"device_id">());
            const std::string_view keys[]{ key };
            const std::string_view args[]{ item.row->get<"id">(), item.previous, item.next };
            batch.eval_sha(sha, keys, args);
        });
        std::size_t conflicts = 0;
        for (std::size_t i = 0; i < replies.size(); ++i) {
            if (replies[i].is_string()) {
                pending[conflicts++] = { pending[i].row, std::move(replies[i]).take_string(), {} };
            }
        }
        pending.resize(conflicts);
    }
}

} // namespace detail

ruvia::task<void> hydrate(ruvia::web_worker_context& context) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    co_await service::infra::initializeOncePerInstance(
        context,
        identity.channels,
        "iot:v3:startup:latest:" + identity.instanceId,
        hydrateRecords
    );
}

ruvia::task<void> hydrateRecords(ruvia::web_worker_context& context) {
    // Redis is the realtime read model. Keep its persisted hashes across a
    // service restart; PostgreSQL repairs metadata and is consulted only for
    // devices whose Redis projection is missing or incomplete.
    // A web worker owns exactly one PostgreSQL connection. Bound recovery result
    // sets so a large protocol definition cannot monopolize that connection for
    // the whole startup or retain every point JSON row in memory at once.
    static constexpr std::size_t kHydrationBatchSize = 32;
    std::string cursor = "00000000-0000-0000-0000-000000000000";
    bool projected = false;
    for (;;) {
        auto pageBuilder = ruvia::db(context).template repository<service::device::entities::DeviceEntity>().query_builder();
        pageBuilder.select({ { "id", (ruvia::db_expr::column(service::device::entities::DeviceEntity::column<"id">().name())).cast(ruvia::db_data_type::text) } }).and_where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column<"deleted_at">().name()).is_null()).and_where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column<"id">().name()) > (ruvia::db_expr::value(cursor)).cast(ruvia::db_data_type::uuid)).add_order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column<"id">().name())).limit(kHydrationBatchSize);
        const auto ids = co_await pageBuilder.get_scalars<std::string>();
        if (ids.empty()) {
            break;
        }
        co_await project(context, ProjectionScope::Device, ids, false, true, false);
        projected = true;
        cursor = ids.back();
        if (ids.size() < kHydrationBatchSize) {
            break;
        }
    }
    if (projected) {
        co_await signalFreshness(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels);
        co_await publishRealtimeChange(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels);
    }
}

std::optional<std::chrono::milliseconds>
deadlineWait(std::int64_t now, std::optional<std::int64_t> deadline) {
    if (!deadline.has_value()) {
        return std::nullopt;
    }
    if (*deadline <= now) {
        return std::chrono::milliseconds::zero();
    }
    return std::chrono::milliseconds(*deadline - now);
}
} // namespace service::telemetry::latest
