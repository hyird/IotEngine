#include "service/features/telemetry/telemetry.processor.h"

#include <algorithm>
#include <array>
#include <initializer_list>
#include <set>
#include <stdexcept>
#include <tuple>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/stop_token.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/live/live.processor.h"
#include "service/features/open_access/event_publisher.h"
#include "service/modules/device/device.tables.entity.h"

namespace service::telemetry {

namespace {

void selectColumns(ruvia::db_query& query, std::initializer_list<std::string_view> columns, std::string_view table = {}) {
    for (const auto column : columns) {
        query.add_select(ruvia::db_expr::table_column(table, column));
    }
}

ruvia::db_expr unpackValue(const ruvia::db_expr& value) {
    return ruvia::db_expr::case_when({ { (ruvia::db_expr::call("jsonb_typeof", { value }) == "object") && ruvia::pg_expr::json_has_key(value, "value"), ruvia::pg_expr::json_get(value, "value") } }, value);
}

} // namespace

void TelemetryProcessor::appendStoragePolicy(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, std::span<const message::ParsedDeviceMessage> messages, bool authoritativeDerivedHistory, const ruvia::db_expr& emptyJson) {
    using Type = ruvia::db_data_type;
    const auto timestamp = [](std::int64_t milliseconds) {
        return ruvia::db_expr::call("to_timestamp", { (ruvia::db_expr::value(milliseconds)).cast(Type::double_) / 1000.0 });
    };
    ruvia::db_query incoming;
    for (std::size_t index = 0; index < messages.size(); ++index) {
        const auto& parsed = messages[index];
        incoming.values({ ruvia::db_expr::value(static_cast<std::int64_t>(index)).cast(Type::big_int), timestamp(parsed.observedAtMs), ruvia::db_expr::value(parsed.messageId).cast(Type::uuid), ruvia::db_expr::value(parsed.deviceId).cast(Type::uuid), ruvia::db_expr::value(parsed.linkId).cast(Type::uuid), ruvia::db_expr::value(parsed.connectionId).cast(Type::uuid), ruvia::db_expr::value(parsed.protocol).cast(Type::text), ruvia::db_expr::value(parsed.source).cast(Type::text), timestamp(parsed.occurredAtMs), ruvia::db_expr::value(parsed.valuesJson).cast(Type::jsonb), ruvia::db_expr::value(message::rawPayloadsJson(parsed.rawPayloads)).cast(Type::jsonb), ruvia::db_expr::value(parsed.storagePolicy).cast(Type::text), ruvia::db_expr::value(parsed.historyOnly).cast(Type::boolean), parsed.configurationDigest.empty() ? ruvia::db_expr::null().cast(Type::text) : ruvia::db_expr::value(parsed.configurationDigest).cast(Type::text), ruvia::db_expr::value(!authoritativeDerivedHistory && parsed.source == "derived" && !parsed.configurationDigest.empty()).cast(Type::boolean), ruvia::db_expr::value(parsed.storageIntervalSeconds).cast(Type::big_int), ruvia::db_expr::value(parsed.sequence).cast(Type::text) });
    }
    ruvia::db_query valid;
    valid.select(ruvia::db_expr::star("incoming")).from("incoming").join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), "current_device", (service::device::entities::DeviceEntity::column<"id">("current_device").to_expr() == ruvia::db_expr::table_column("incoming", "device_id")) && ((service::device::entities::DeviceEntity::column<"link_id">("current_device").to_expr() == ruvia::db_expr::table_column("incoming", "link_id")) || ruvia::db_expr::table_column("incoming", "history_only").is_true()));
    ruvia::db_query requested;
    requested.select(ruvia::db_expr::column("device_id")).distinct().from("valid_incoming");
    ruvia::db_query states;
    selectColumns(states, { "device_id", "last_observed_at", "last_observed_id", "last_data" }, "state");
    states.from(persistence::DeviceDataIngestStateEntity::table_name(), "state").join_using(ruvia::db_join_type::inner, "requested", { persistence::DeviceDataIngestStateEntity::column<"device_id">().name() });
    ruvia::db_query ordered;
    ordered.select(ruvia::db_expr::star("incoming"))
        .from("valid_incoming", "incoming")
        .join_using(ruvia::db_join_type::inner, "states", { "device_id" });
    ruvia::pg_query incomingPoints;
    incomingPoints.select({ ruvia::db_expr::table_column("ordered", "input_sequence"), ruvia::db_expr::table_column("ordered", "device_id"), ruvia::db_expr::table_column("ordered", "report_time"), (ruvia::db_expr::table_column("ordered", "id")).as("record_id"), (ruvia::db_expr::table_column("point", "key")).as("element_id"), unpackValue(ruvia::db_expr::table_column("point", "value")).as("point_value") })
        .from("ordered")
        .and_where(ruvia::db_expr::table_column("ordered", "history_only").is_false())
        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_each", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("ordered", "data"), "values"), emptyJson }) }), "point", {}, { .lateral_ = true });
    ruvia::db_query timeline;
    timeline.select({ ruvia::db_expr::column("input_sequence"), ruvia::db_expr::column("device_id"), ruvia::db_expr::column("element_id"), (ruvia::db_expr::column("report_time")).as("observed_at"), ruvia::db_expr::column("record_id"), ruvia::db_expr::column("point_value"), ((ruvia::db_expr::value(false)).cast(Type::boolean)).as("baseline") }).from("incoming_points");
    ruvia::db_query baseline;
    baseline.select({ (ruvia::db_expr::null()).cast(Type::big_int), service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"device_id">("latest").to_expr(), service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"element_id">("latest").to_expr(), service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"observed_at">("latest").to_expr(), service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"record_id">("latest").to_expr(), unpackValue(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">("latest").to_expr()), (ruvia::db_expr::value(true)).cast(Type::boolean) })
        .from(service::telemetry::latest::persistence::DeviceLatestValueEntity::table_name(), "latest")
        .join_using(ruvia::db_join_type::inner, "requested", { latest::persistence::DeviceLatestValueEntity::column<"device_id">().name() });
    timeline.combine(ruvia::db_set_operation::union_all, baseline);
    ruvia::db_query pointLagged;

    const std::array<ruvia::db_expr, 2> windowPartition1{ { ruvia::db_expr::column("device_id"), ruvia::db_expr::column("element_id") } };
    const std::array<ruvia::db_order_term, 4> windowOrder2{ { { ruvia::db_expr::column("observed_at") }, { ruvia::db_expr::column("record_id") }, { ruvia::db_expr::column("baseline"), ruvia::order_direction::desc }, { ruvia::db_expr::column("input_sequence"), ruvia::order_direction::asc, ruvia::db_nulls_order::first } } };
    const ruvia::db_window_options pointOrder{ .partition_by_ = windowPartition1,
                                               .order_by_ = windowOrder2 };
    pointLagged.select({ ruvia::db_expr::star("timeline"), ((ruvia::db_expr::call("lag", { ruvia::db_expr::column("point_value") })).over(pointOrder)).as("prior_value"), ((ruvia::db_expr::call("lag", { (ruvia::db_expr::value(true)).cast(Type::boolean) })).over(pointOrder)).as("prior_present") }).from("point_timeline", "timeline");
    ruvia::db_query changes;
    changes.select({ ruvia::db_expr::column("input_sequence"), (ruvia::pg_expr::bool_or(ruvia::db_expr::column("prior_present").is_null() || ruvia::db_expr::column("point_value").is_distinct_from(ruvia::db_expr::column("prior_value")))).as("changed") })
        .from("point_lagged")
        .and_where(ruvia::db_expr::column("baseline").is_false())
        .group_by({ ruvia::db_expr::column("input_sequence") });
    // 存储策略：report 每条上报都是候选，change 只有任一点位与前一观测不同才是候选；history_only 另行处理。
    ruvia::db_query policy;
    const ruvia::db_expr policyAccepted = (ruvia::db_expr::table_column("ordered", "storage_policy") == "report") || ((ruvia::db_expr::table_column("ordered", "storage_policy") == "change") && ruvia::db_expr::table_column("point_changes", "changed").is_true());
    // 存储流：平台派生样本为 derived，其余按样本模型（主协议或附加 ExternalIO 方案）区分，无模型为 device。
    const auto modelStream = ((ruvia::pg_expr::json_path_text(ruvia::db_expr::table_column("ordered", "data"), { "model", "id" })).cast(Type::uuid)).cast(Type::text);
    const auto stream = ruvia::db_expr::case_when({ { ruvia::db_expr::table_column("ordered", "source") == "derived", (ruvia::db_expr::value("derived")).cast(Type::text) } }, ruvia::db_expr::coalesce({ modelStream, (ruvia::db_expr::value("device")).cast(Type::text) }));
    policy.select({ ruvia::db_expr::star("ordered"), (policyAccepted).as("policy_accepted"), (stream).as("stream") }).from("ordered").join_using(ruvia::db_join_type::left, "point_changes", { "input_sequence" });
    // 存储间隔：每个存储流的候选按观测时间、记录 ID、批内顺序编号，从持久锚点（该流最近落库的观测时间）开始逐条判定。
    using StorageState = service::telemetry::persistence::DeviceDataStorageStateEntity;
    ruvia::db_query candidates;
    const std::array<ruvia::db_expr, 2> streamPartition{ { ruvia::db_expr::table_column("policy", "device_id"), ruvia::db_expr::table_column("policy", "stream") } };
    const std::array<ruvia::db_order_term, 3> streamOrder{ { { ruvia::db_expr::table_column("policy", "report_time") }, { ruvia::db_expr::table_column("policy", "id") }, { ruvia::db_expr::table_column("policy", "input_sequence") } } };
    const ruvia::db_window_options streamWindow{ .partition_by_ = streamPartition,
                                                 .order_by_ = streamOrder };
    candidates.select({ ruvia::db_expr::table_column("policy", "input_sequence"), ruvia::db_expr::table_column("policy", "device_id"), ruvia::db_expr::table_column("policy", "stream"), ruvia::db_expr::table_column("policy", "report_time"), ruvia::db_expr::table_column("policy", "storage_interval"), ((ruvia::db_expr::call("row_number")).over(streamWindow)).as("position"), StorageState::column<"last_stored_at">("anchor").as("anchor") })
        .from("policy")
        .join_using(ruvia::db_join_type::left, StorageState::table_name(), "anchor", { StorageState::column<"device_id">().name(), StorageState::column<"stream">().name() })
        .and_where(ruvia::db_expr::table_column("policy", "policy_accepted"))
        .and_where(ruvia::db_expr::table_column("policy", "history_only").is_false())
        .and_where(ruvia::db_expr::table_column("policy", "journal_derived").is_false());
    // 间隔为 0、流无锚点，或观测时间不早于锚点加间隔时落库；落库样本把锚点推进到较晚的观测时间。
    const auto keeps = [](std::string_view candidate, std::string_view previous) -> ruvia::db_expr {
        const auto interval = ruvia::db_expr::table_column(candidate, "storage_interval");
        const auto anchor = ruvia::db_expr::table_column(previous, "anchor");
        const auto elapsed = ruvia::db_expr::table_column(candidate, "report_time") >= (anchor + (ruvia::pg_expr::interval("1 second") * interval));
        return ((interval == ruvia::db_expr::value(std::int64_t{ 0 })) || anchor.is_null()) || elapsed;
    };
    const auto advance = [](const ruvia::db_expr& kept, std::string_view candidate, std::string_view previous) {
        return ruvia::db_expr::case_when({ { kept, ruvia::db_expr::greatest({ ruvia::db_expr::table_column(previous, "anchor"), ruvia::db_expr::table_column(candidate, "report_time") }) } }, ruvia::db_expr::table_column(previous, "anchor"));
    };
    ruvia::db_query scan;
    const auto keepHead = keeps("head", "head");
    scan.select({ ruvia::db_expr::table_column("head", "input_sequence"), ruvia::db_expr::table_column("head", "device_id"), ruvia::db_expr::table_column("head", "stream"), ruvia::db_expr::table_column("head", "position"), keepHead.as("kept"), advance(keepHead, "head", "head").as("anchor") })
        .from("storage_candidates", "head")
        .and_where(ruvia::db_expr::table_column("head", "position") == ruvia::db_expr::value(std::int64_t{ 1 }));
    ruvia::db_query scanStep;
    const auto keepNext = keeps("next", "scanned");
    scanStep.select({ ruvia::db_expr::table_column("next", "input_sequence"), ruvia::db_expr::table_column("next", "device_id"), ruvia::db_expr::table_column("next", "stream"), ruvia::db_expr::table_column("next", "position"), keepNext.as("kept"), advance(keepNext, "next", "scanned").as("anchor") })
        .from("storage_scan", "scanned")
        .join(ruvia::db_join_type::inner, "storage_candidates", "next", ruvia::db_expr::table_column("next", "device_id") == ruvia::db_expr::table_column("scanned", "device_id") && ruvia::db_expr::table_column("next", "stream") == ruvia::db_expr::table_column("scanned", "stream") && ruvia::db_expr::table_column("next", "position") == ruvia::db_expr::table_column("scanned", "position") + ruvia::db_expr::value(std::int64_t{ 1 }));
    scan.combine(ruvia::db_set_operation::union_all, scanStep);
    // history_only（旧配置纪元样本与派生回放）保持原语义：不受存储策略与存储间隔约束，也不推进锚点。
    ruvia::db_query filtered;
    const ruvia::db_expr accepted = ruvia::db_expr::table_column("policy", "history_only").is_true() || ruvia::db_expr::table_column("scan", "kept").is_true();
    filtered.select({ ruvia::db_expr::star("policy"), (accepted).as("accepted") }).from("policy").join_using(ruvia::db_join_type::left, "storage_scan", "scan", { "input_sequence" });
    const ruvia::pg_cte_options materialized{ .materialization_ = ruvia::pg_materialization::materialized };
    const ruvia::pg_cte_options recursive{ .recursive_ = true };

    const std::array<ruvia::borrowed_text, 17> sourceColumns8{ { "input_sequence", "report_time", "id", "device_id", "link_id", "connection_id", "protocol", "source", "occurred_at", "data", "raw_payload_hex", "storage_policy", "history_only", "configuration_digest", "journal_derived", "storage_interval", "sequence" } };
    ruvia::pg_query_builder(persistedBuilder).with("incoming", incoming, { .columns_ = sourceColumns8 }).with("valid_incoming", valid, materialized).with("requested", requested, materialized).with("states", states, materialized).with("ordered", ordered).with("incoming_points", incomingPoints.query(), materialized).with("point_timeline", timeline, materialized).with("point_lagged", pointLagged, materialized).with("point_changes", changes, materialized).with("policy", policy, materialized).with("storage_candidates", candidates, materialized).with("storage_scan", scan, recursive).with("filtered", filtered, materialized);
}

void TelemetryProcessor::appendHistoryWrites(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, ruvia::db_write_query_builder<service::device::entities::DeviceDataAcquisitionEntity>& insertedAcqBuilder, ruvia::db_write_query_builder<service::device::entities::DeviceDataEntity>& insertedBuilder, ruvia::db_write_query_builder<persistence::DeviceDataStorageStateEntity>& storedAnchorsBuilder, const ruvia::db_expr& emptyJson) {
    using Type = ruvia::db_data_type;
    using StorageState = service::telemetry::persistence::DeviceDataStorageStateEntity;
    using Acquisition = service::device::entities::DeviceDataAcquisitionEntity;
    using Data = service::device::entities::DeviceDataEntity;

    const auto model = ruvia::pg_expr::json_get(ruvia::db_expr::table_column("filtered", "data"), "model");
    const auto modelIdExpr = (ruvia::pg_expr::json_get_text(model, "id")).cast(Type::uuid);
    const auto functionCodeExpr = ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("filtered", "data"), "function_code");

    ruvia::db_query acquisitionRows;
    acquisitionRows
        .select({ ruvia::db_expr::table_column("filtered", "id"), ruvia::db_expr::table_column("filtered", "report_time"), ruvia::db_expr::table_column("filtered", "device_id"), ruvia::db_expr::table_column("filtered", "link_id"), ruvia::db_expr::table_column("filtered", "connection_id"), ruvia::db_expr::table_column("filtered", "protocol"), ruvia::db_expr::table_column("filtered", "source"), ruvia::db_expr::table_column("filtered", "occurred_at"), functionCodeExpr, ruvia::db_expr::table_column("filtered", "raw_payload_hex"), modelIdExpr, ruvia::db_expr::table_column("filtered", "configuration_digest") })
        .from("filtered")
        .and_where(ruvia::db_expr::table_column("filtered", "accepted"))
        .and_where(ruvia::db_expr::table_column("filtered", "journal_derived").is_false());
    const std::array<std::string_view, 12> insertedAcqColumns{ Acquisition::column<"id">().name(), Acquisition::column<"report_time">().name(), Acquisition::column<"device_id">().name(), Acquisition::column<"link_id">().name(), Acquisition::column<"connection_id">().name(), Acquisition::column<"protocol">().name(), Acquisition::column<"source">().name(), Acquisition::column<"occurred_at">().name(), Acquisition::column<"function_code">().name(), Acquisition::column<"raw_payload_hex">().name(), Acquisition::column<"model_id">().name(), Acquisition::column<"configuration_digest">().name() };
    const std::array<ruvia::borrowed_text, 2> acqConflictTarget{ { Acquisition::column<"id">().name(), Acquisition::column<"report_time">().name() } };
    const std::array<ruvia::db_assignment, 1> acqConflictUpdates{ { Acquisition::column<"raw_payload_hex">().set_excluded() } };
    const auto acqNeedsRawPayload = (ruvia::db_expr::call("jsonb_array_length", { Acquisition::column<"raw_payload_hex">().to_expr() }) == ruvia::db_expr::value(std::int64_t{ 0 })) && (ruvia::db_expr::call("jsonb_array_length", { Acquisition::column<"raw_payload_hex">().excluded() }) > ruvia::db_expr::value(std::int64_t{ 0 }));
    insertedAcqBuilder.insert_from(insertedAcqColumns, acquisitionRows).on_conflict({ .conflict_target_ = acqConflictTarget, .update_set_ = acqConflictUpdates, .update_where_ = acqNeedsRawPayload }).returning({ Acquisition::column<"device_id">().select() });

    const auto rawPoint = ruvia::db_expr::table_column("point", "value");
    const auto isPointObjectOnly = ruvia::db_expr::call("jsonb_typeof", { rawPoint }) == "object";
    const auto pointVal = unpackValue(rawPoint);
    const auto pointValText = ruvia::pg_expr::json_get_text(ruvia::pg_expr::jsonb_build_object({ ruvia::db_expr::value("v"), pointVal }), "v");
    const auto rawValueType = ruvia::db_expr::case_when({ { isPointObjectOnly, ruvia::pg_expr::json_get_text(rawPoint, "value_type") } }, (ruvia::db_expr::null()).cast(Type::text));
    const auto isImageType = isPointObjectOnly && ruvia::pg_expr::json_text_equals(rawPoint, "type", "JPEG");
    const auto valJsonType = ruvia::db_expr::call("jsonb_typeof", { pointVal });
    const auto inferredType = ruvia::db_expr::case_when(
        { { isImageType, ruvia::db_expr::value("media") },
          { valJsonType == "number", ruvia::db_expr::value("number") },
          { valJsonType == "boolean", ruvia::db_expr::value("boolean") },
          { valJsonType == "string", ruvia::db_expr::value("string") },
          { valJsonType == "null", ruvia::db_expr::value("null") } },
        ruvia::db_expr::value("json")
    );
    const auto valueType = ruvia::db_expr::coalesce({ rawValueType, inferredType });
    const auto pointName = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { isPointObjectOnly, ruvia::pg_expr::json_get_text(rawPoint, "name") } }, (ruvia::db_expr::null()).cast(Type::text)), ruvia::db_expr::table_column("point", "key") });
    const auto pointUnit = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { isPointObjectOnly, ruvia::pg_expr::json_get_text(rawPoint, "unit") } }, (ruvia::db_expr::null()).cast(Type::text)), ruvia::db_expr::value("") });
    const auto pointQuality = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { isPointObjectOnly, ruvia::pg_expr::json_get_text(rawPoint, "quality") } }, (ruvia::db_expr::null()).cast(Type::text)), ruvia::db_expr::case_when({ { valueType == "null", ruvia::db_expr::value("missing") } }, ruvia::db_expr::value("good")) });

    const auto isNumber = valueType == "number";
    const auto safeValText = ruvia::db_expr::coalesce({ pointValText, ruvia::db_expr::value("") });
    const auto fitsBigInt = ruvia::db_expr::case_when(
        { { ruvia::pg_expr::regex(safeValText, "^-?[0-9]{1,18}$"), ruvia::db_expr::value(true) },
          { ruvia::pg_expr::regex(safeValText, "^-?[0-9]{19}$"),
            ((pointValText).cast(Type::numeric) >= (ruvia::db_expr::value("-9223372036854775808")).cast(Type::numeric)) && ((pointValText).cast(Type::numeric) <= (ruvia::db_expr::value("9223372036854775807")).cast(Type::numeric)) } },
        ruvia::db_expr::value(false)
    );
    const auto valueInt = ruvia::db_expr::case_when(
        { { isNumber && (valJsonType == "number"),
            ruvia::db_expr::case_when({ { fitsBigInt, (pointValText).cast(Type::big_int) } }, (ruvia::db_expr::null()).cast(Type::big_int)) } },
        (ruvia::db_expr::null()).cast(Type::big_int)
    );
    const auto valueDouble = ruvia::db_expr::case_when(
        { { isNumber && (valJsonType == "number"),
            (pointValText).cast(Type::double_) } },
        (ruvia::db_expr::null()).cast(Type::double_)
    );
    const auto valueBool = ruvia::db_expr::case_when(
        { { (valueType == "boolean") && (valJsonType == "boolean"),
            (pointValText).cast(Type::boolean) } },
        (ruvia::db_expr::null()).cast(Type::boolean)
    );
    const auto isHugeInteger = ruvia::pg_expr::regex(safeValText, "^-?[0-9]{19,}$");
    const auto valueText = ruvia::db_expr::case_when(
        { { (valueType == "string") || (valueType == "media"), pointValText },
          { valueType == "json", (pointVal).cast(Type::text) },
          { isNumber && (valJsonType == "number"),
            ruvia::db_expr::case_when({ { fitsBigInt.is_false() && isHugeInteger, pointValText } }, (ruvia::db_expr::null()).cast(Type::text)) } },
        (ruvia::db_expr::null()).cast(Type::text)
    );

    ruvia::pg_query pointRows;
    pointRows
        .select({ ruvia::db_expr::table_column("filtered", "report_time"), ruvia::db_expr::table_column("filtered", "id"), ruvia::db_expr::table_column("filtered", "device_id"), ruvia::db_expr::table_column("point", "key"), ruvia::db_expr::table_column("filtered", "link_id"), ruvia::db_expr::table_column("filtered", "connection_id"), ruvia::db_expr::table_column("filtered", "protocol"), ruvia::db_expr::table_column("filtered", "source"), ruvia::db_expr::table_column("filtered", "occurred_at"), modelIdExpr, ruvia::db_expr::table_column("filtered", "configuration_digest"), functionCodeExpr, pointName, pointUnit, valueType, pointQuality, valueInt, valueDouble, valueBool, valueText })
        .from("filtered")
        .and_where(ruvia::db_expr::table_column("filtered", "accepted"))
        .and_where(ruvia::db_expr::table_column("filtered", "journal_derived").is_false())
        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_each", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("filtered", "data"), "values"), emptyJson }) }), "point", {}, { .lateral_ = true });

    const std::array<std::string_view, 20> insertedColumns{ Data::column<"report_time">().name(), Data::column<"acquisition_id">().name(), Data::column<"device_id">().name(), Data::column<"point_id">().name(), Data::column<"link_id">().name(), Data::column<"connection_id">().name(), Data::column<"protocol">().name(), Data::column<"source">().name(), Data::column<"occurred_at">().name(), Data::column<"model_id">().name(), Data::column<"configuration_digest">().name(), Data::column<"function_code">().name(), Data::column<"point_name">().name(), Data::column<"unit">().name(), Data::column<"value_type">().name(), Data::column<"quality">().name(), Data::column<"value_int">().name(), Data::column<"value_double">().name(), Data::column<"value_bool">().name(), Data::column<"value_text">().name() };
    const std::array<ruvia::borrowed_text, 4> sourceColumns3{ { Data::column<"device_id">().name(), Data::column<"point_id">().name(), Data::column<"report_time">().name(), Data::column<"acquisition_id">().name() } };
    insertedBuilder.insert_from(insertedColumns, pointRows.query()).on_conflict({ .conflict_target_ = sourceColumns3, .do_nothing_ = true }).returning({ Data::column<"device_id">().select() });
    ruvia::db_query anchors;
    anchors.select({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("stream"), (ruvia::db_expr::max)(ruvia::db_expr::column("anchor")) }).from("storage_scan").and_where(ruvia::db_expr::column("kept")).group_by({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("stream") });
    const std::array<std::string_view, 3> anchorColumns{ StorageState::column<"device_id">().name(), StorageState::column<"stream">().name(), StorageState::column<"last_stored_at">().name() };
    const std::array<ruvia::borrowed_text, 2> anchorKeys{ { StorageState::column<"device_id">().name(), StorageState::column<"stream">().name() } };
    const std::array<ruvia::db_assignment, 1> anchorUpdates{ { StorageState::column<"last_stored_at">().set_excluded() } };

    storedAnchorsBuilder.insert_from(anchorColumns, anchors).on_conflict({ .conflict_target_ = anchorKeys, .update_set_ = anchorUpdates, .update_where_ = StorageState::column<"last_stored_at">().excluded() > StorageState::column<"last_stored_at">().to_expr() });
    ruvia::pg_query_builder(persistedBuilder).with("inserted_acquisitions", insertedAcqBuilder.query()).with("inserted", insertedBuilder.query()).with("storage_anchors", storedAnchorsBuilder.query());
}

void TelemetryProcessor::appendLatestWrites(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, ruvia::db_write_query_builder<latest::persistence::DeviceLatestValueEntity>& latestValuesBuilder, ruvia::db_write_query_builder<persistence::DeviceDataIngestStateEntity>& stateUpdatedBuilder, const ruvia::db_expr& emptyJson) {
    ruvia::db_query newObserved;

    const std::array<ruvia::db_expr, 1> windowPartition4{ { ruvia::db_expr::table_column("incoming", "device_id") } };
    const std::array<ruvia::db_order_term, 2> windowOrder5{ { { ruvia::db_expr::table_column("incoming", "report_time"), ruvia::order_direction::desc }, { ruvia::db_expr::table_column("incoming", "id"), ruvia::order_direction::desc } } };
    const ruvia::db_window_options newestOrder{ .partition_by_ = windowPartition4,
                                                .order_by_ = windowOrder5 };
    newObserved.select({ ruvia::db_expr::star("incoming"), ((ruvia::db_expr::call("row_number")).over(newestOrder)).as("newest") })
        .from("valid_incoming", "incoming")
        .and_where(ruvia::db_expr::table_column("incoming", "history_only").is_false())
        .join_using(ruvia::db_join_type::inner, "states", { "device_id" })
        .and_where(ruvia::db_expr::table_column("states", "last_observed_at").is_null() || ruvia::db_tuple({ ruvia::db_expr::table_column("incoming", "report_time"), ruvia::db_expr::table_column("incoming", "id") }) > ruvia::db_tuple({ ruvia::db_expr::table_column("states", "last_observed_at"), ruvia::db_expr::table_column("states", "last_observed_id") }));
    ruvia::db_query observed;
    observed.select({ ruvia::db_expr::table_column("newest", "device_id"), (ruvia::db_expr::table_column("newest", "report_time")).as("last_observed_at"), (ruvia::db_expr::table_column("newest", "id")).as("last_observed_id"), (ruvia::db_expr::table_column("newest", "data")).as("last_data"), (ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("previous", "data"), ruvia::db_expr::table_column("states", "last_data") })).as("previous_data") })
        .from("new_observed", "newest")
        .join_using(ruvia::db_join_type::inner, "states", { "device_id" })
        .join(ruvia::db_join_type::left, "new_observed", "previous", ruvia::db_expr::table_column("previous", "device_id") == ruvia::db_expr::table_column("newest", "device_id") && ruvia::db_expr::table_column("previous", "newest") == ruvia::db_expr::value(2))
        .and_where(ruvia::db_expr::table_column("newest", "newest") == ruvia::db_expr::value(1));
    ruvia::pg_query latestElements;
    latestElements.select({ ruvia::db_expr::table_column("incoming", "device_id"), (ruvia::db_expr::table_column("point", "key")).as("element_id"), ruvia::db_expr::table_column("point", "value"), (ruvia::db_expr::table_column("incoming", "report_time")).as("observed_at"), ruvia::db_expr::table_column("incoming", "sequence"), (ruvia::db_expr::table_column("incoming", "id")).as("record_id") })
        .distinct_on({ ruvia::db_expr::table_column("incoming", "device_id"), ruvia::db_expr::table_column("point", "key") })
        .from("valid_incoming", "incoming")
        .and_where(ruvia::db_expr::table_column("incoming", "history_only").is_false())
        .join_using(ruvia::db_join_type::inner, "states", { "device_id" })
        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_each", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("incoming", "data"), "values"), emptyJson }) }), "point", {}, { .lateral_ = true })
        .add_order_by(ruvia::db_expr::table_column("incoming", "device_id"))
        .add_order_by(ruvia::db_expr::table_column("point", "key"))
        .add_order_by(ruvia::db_expr::table_column("incoming", "report_time"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::table_column("incoming", "sequence"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::table_column("incoming", "id"), ruvia::order_direction::desc);
    ruvia::db_query latestRows;
    selectColumns(latestRows, { "device_id", "element_id", "value", "observed_at", "sequence", "record_id" });
    latestRows.add_select(ruvia::db_expr::now()).from("latest_elements");
    using Latest = service::telemetry::latest::persistence::DeviceLatestValueEntity;
    const std::array<std::string_view, 7> latestValuesColumns{ Latest::column<"device_id">().name(), Latest::column<"element_id">().name(), Latest::column<"value">().name(), Latest::column<"observed_at">().name(), Latest::column<"sequence">().name(), Latest::column<"record_id">().name(), Latest::column<"updated_at">().name() };

    const std::array<ruvia::borrowed_text, 2> sourceColumns6{ { Latest::column<"device_id">().name(), Latest::column<"element_id">().name() } };
    const std::array<ruvia::db_assignment, 5> conflictUpdates7{ { Latest::column<"value">().set_excluded(), Latest::column<"observed_at">().set_excluded(), Latest::column<"sequence">().set_excluded(), Latest::column<"record_id">().set_excluded(), Latest::column<"updated_at">().set_now() } };

    latestValuesBuilder.insert_from(latestValuesColumns, latestRows).on_conflict({ .conflict_target_ = sourceColumns6, .update_set_ = conflictUpdates7, .update_where_ = ruvia::db_tuple({ Latest::column<"observed_at">().excluded(), Latest::column<"sequence">().excluded(), Latest::column<"record_id">().excluded() }) > ruvia::db_tuple({ Latest::column<"observed_at">().to_expr(), Latest::column<"sequence">().to_expr(), Latest::column<"record_id">().to_expr() }) }).returning({ Latest::column<"device_id">().select() });
    const auto barrier = [&](std::string_view table, std::string_view countName) {
        ruvia::db_query query;
        query.select((ruvia::db_expr::count()).as(countName)).from(table);
        return query;
    };
    auto acqBarrier = barrier("inserted_acquisitions", "acq_count");
    auto insertedBarrier = barrier("inserted", "inserted_count");
    ruvia::pg_write_query_builder(stateUpdatedBuilder.set(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_at">().set(ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("observed", "last_observed_at"), service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_at">("state").to_expr() }))).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_id">().set(ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("observed", "last_observed_id"), service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_observed_id">("state").to_expr() }))).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_data">().set(ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("observed", "last_data"), service::telemetry::persistence::DeviceDataIngestStateEntity::column<"last_data">("state").to_expr() }))).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"previous_data">().set(ruvia::db_expr::case_when({ { ruvia::db_expr::table_column("observed", "device_id").is_null(), service::telemetry::persistence::DeviceDataIngestStateEntity::column<"previous_data">("state").to_expr() } }, ruvia::db_expr::table_column("observed", "previous_data")))).set(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"updated_at">().set_now())).update_from_cte("requested", "storage").builder().join_cte(ruvia::db_join_type::left, "observed_summary", "observed", ruvia::db_expr::table_column("storage", "device_id") == ruvia::db_expr::table_column("observed", "device_id")).join(ruvia::db_join_type::cross, acqBarrier, "acq_barrier", {}).join(ruvia::db_join_type::cross, insertedBarrier, "inserted_barrier", {}).and_where(service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">("state").to_expr() == ruvia::db_expr::table_column("storage", "device_id")).and_where(ruvia::db_expr::table_column("acq_barrier", "acq_count") >= ruvia::db_expr::value(0)).and_where(ruvia::db_expr::table_column("inserted_barrier", "inserted_count") >= ruvia::db_expr::value(0)).returning({ service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">("state").select() });
    auto updateBarrier = barrier("state_updated", "updated_count");
    auto latestBarrier = barrier("latest_values", "latest_count");
    const ruvia::pg_cte_options materialized{ .materialization_ = ruvia::pg_materialization::materialized };
    ruvia::pg_query_builder(persistedBuilder).with("new_observed", newObserved, materialized).with("observed_summary", observed, materialized).with("latest_elements", latestElements.query(), materialized).with("latest_values", latestValuesBuilder.query()).with("state_updated", stateUpdatedBuilder.query()).builder().select({ { "updated_count", ruvia::db_expr::table_column("update_barrier", "updated_count") }, { "latest_count", ruvia::db_expr::table_column("latest_barrier", "latest_count") } }).with("update_barrier", updateBarrier).from_cte("update_barrier").join(ruvia::db_join_type::cross, latestBarrier, "latest_barrier", {});
}

ruvia::task<void> TelemetryProcessor::persistTransaction(ruvia::db_transaction& transaction, std::span<const message::ParsedDeviceMessage> messages, bool authoritativeDerivedHistory) {
    using Type = ruvia::db_data_type;

    std::set<std::string_view> deviceIds;
    for (const auto& value : messages) {
        deviceIds.insert(value.deviceId);
    }
    ruvia::db_query requestedDevices;
    for (const auto deviceId : deviceIds) {
        requestedDevices.values({ (ruvia::db_expr::value(deviceId)).cast(Type::uuid) });
    }
    auto locksBuilder = transaction.template repository<service::telemetry::persistence::DeviceDataIngestStateEntity>().query_builder("requested");

    const std::array<ruvia::borrowed_text, 1> sourceColumns9{ { "device_id" } };
    locksBuilder.with("requested", requestedDevices, { .columns_ = sourceColumns9 }).select({ { "acquired_lock", ruvia::db_expr::call("pg_advisory_xact_lock", { ruvia::db_expr::call("hashtextextended", { (ruvia::db_expr::column("device_id")).cast(Type::text), (ruvia::db_expr::value(service::message::lock::kTelemetryDeviceSeed)).cast(Type::big_int) }) }) } }).from_cte("requested").add_order_by(ruvia::db_expr::table_column("requested", "device_id"));
    (void)co_await locksBuilder.get_raw_many();
    ruvia::db_query deviceRows;
    deviceRows.select(ruvia::db_expr::column("device_id")).from("requested");
    const std::array<std::string_view, 1> seedColumns{ service::telemetry::persistence::DeviceDataIngestStateEntity::column<"device_id">().name() };
    auto seedBuilder = transaction.template repository<service::telemetry::persistence::DeviceDataIngestStateEntity>().insert_builder();

    seedBuilder.with("requested", requestedDevices, { .columns_ = sourceColumns9 }).insert_from(seedColumns, deviceRows).on_conflict({ .conflict_target_ = sourceColumns9, .do_nothing_ = true });
    (void)co_await seedBuilder.execute();
    auto persisted = persistenceQuery(transaction, messages, authoritativeDerivedHistory);
    (void)co_await persisted.get_raw_many();
}

ruvia::task<void> TelemetryProcessor::persistSnapshotDerived(ruvia::web_worker_context&, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view digest, std::string_view deviceId, const std::vector<message::ParsedDeviceMessage>& messages, bool replace) {
    using Data = service::device::entities::DeviceDataEntity;
    using Acquisition = service::device::entities::DeviceDataAcquisitionEntity;
    if (replace) {
        auto removeData = transaction.template repository<Data>().delete_builder();
        removeData.where(((Data::column<"connection_id">() == nodeId) && (Data::column<"device_id">() == deviceId) && (Data::column<"configuration_digest">() == digest) && (Data::column<"source">() == "derived")));
        (void)co_await removeData.execute();
        auto removeAcquisition = transaction.template repository<Acquisition>().delete_builder();
        removeAcquisition.where(((Acquisition::column<"connection_id">() == nodeId) && (Acquisition::column<"device_id">() == deviceId) && (Acquisition::column<"configuration_digest">() == digest) && (Acquisition::column<"source">() == "derived")));
        (void)co_await removeAcquisition.execute();
    }
    constexpr std::size_t batchSize = 128;
    for (std::size_t offset = 0; offset < messages.size(); offset += batchSize) {
        const auto count = (std::min)(batchSize, messages.size() - offset);
        co_await persistTransaction(transaction, std::span{ messages }.subspan(offset, count), true);
    }
}

ruvia::task<void> TelemetryProcessor::persist(ruvia::web_worker_context& context, const std::vector<message::ParsedDeviceMessage>& messages) {
    if (messages.empty()) {
        co_return;
    }
    co_await ruvia::db(context, "background").in_transaction([&messages](ruvia::db_transaction& transaction) {
        return persistTransaction(transaction, messages);
    });
}

ruvia::task<void> TelemetryProcessor::apply(ruvia::web_worker_context& context, Consumer consumer, const std::vector<message::StreamMessage>& messages) {
    if (consumer == Consumer::Dispatch) {
        co_await ingest(context, messages);
        co_return;
    }
    std::vector<message::ParsedDeviceMessage> parsedMessages;
    parsedMessages.reserve(messages.size());
    for (const auto& message : messages) {
        auto parsed = message::parsedFrom(message);
        contract::repairInvalidUtf8(parsed);
        if (consumer != Consumer::Latest && contract::isSl651EmptyReport(parsed)) {
            continue;
        }
        parsedMessages.push_back(std::move(parsed));
    }
    if (parsedMessages.empty()) {
        co_return;
    }
    co_await service::configuration::fenceAcquisition(context, parsedMessages);
    if (consumer != Consumer::History) {
        std::erase_if(parsedMessages, [](const auto& value) {
            return value.historyOnly;
        });
    } else {
        std::erase_if(parsedMessages, [](const auto& value) {
            return value.historyOnly && value.source == "derived" && !value.configurationDigest.empty();
        });
    }
    if (parsedMessages.empty()) {
        co_return;
    }
    const auto redis = ruvia::redis(context);
    const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
    switch (consumer) {
        case Consumer::History: {
            co_await persist(context, parsedMessages);
            std::vector<std::string> deviceIds;
            deviceIds.reserve(parsedMessages.size());
            for (const auto& parsed : parsedMessages) {
                if (parsed.source != "derived" || parsed.configurationDigest.empty()) {
                    deviceIds.emplace_back(parsed.deviceId);
                }
            }
            std::ranges::sort(deviceIds);
            deviceIds.erase(std::unique(deviceIds.begin(), deviceIds.end()), deviceIds.end());
            // Latest publishes device.realtime for the same samples; History
            // only tells readers of persisted rows (open history stream).
            if (!deviceIds.empty()) {
                co_await service::live::publish(redis, scope, service::message::live::topic::kDeviceHistory, deviceIds);
            }
            break;
        }
        case Consumer::Latest:
            co_await latest::update(redis, scope, parsedMessages);
            break;
        case Consumer::Delivery:
            co_await service::access::event::publishMany(redis, scope, parsedMessages);
            break;
        case Consumer::Dispatch:
            break;
    }
}

ruvia::task<void> TelemetryProcessor::ingest(ruvia::web_worker_context& context, const std::vector<message::StreamMessage>& messages) {
    co_await fanout(ruvia::redis(context), context.worker_state<std::optional<common::WorkerIdentity>>().value().channels, messages);
}

std::string consumerStream(Consumer consumer) {
    switch (consumer) {
        case Consumer::History:
            return std::string(message::telemetry::kHistoryStream);
        case Consumer::Latest:
            return std::string(message::telemetry::kLatestStream);
        case Consumer::Delivery:
            return std::string(message::telemetry::kDeliveryStream);
        case Consumer::Dispatch:
            break;
    }
    return message::parsedStream();
}

common::TelemetryPort projectionPort() {
    return common::TelemetryPort{
        .initializeDevice = &TelemetryProcessor::initializeDevice<ruvia::context>,
        .projectDevice = &TelemetryProcessor::projectDevice<ruvia::context>,
        .projectProtocol = &TelemetryProcessor::projectProtocol<ruvia::context>,
        .eraseDevice = &TelemetryProcessor::eraseDevice<ruvia::context>,
    };
}

} // namespace service::telemetry
