#include "service/features/telemetry/telemetry.processor.h"

#include <algorithm>
#include <array>
#include <initializer_list>
#include <map>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/model_json.h>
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
    // -> 对缺键和非对象返回 SQL NULL，显式的 JSON null 则仍是一个 jsonb 值。
    return ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(value, "value"), value });
}

ruvia::db_expr timestamp(const ruvia::db_expr& milliseconds) {
    return ruvia::db_expr::call("to_timestamp", { milliseconds.cast(ruvia::db_data_type::double_) / 1000.0 });
}

RUVIA_MODEL(
    HistoryInput,
    RUVIA_REQUIRED_FIELD(input_sequence, std::int64_t),
    RUVIA_REQUIRED_FIELD(observed_at_ms, std::int64_t),
    RUVIA_REQUIRED_FIELD(id, ruvia::uuid),
    RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid),
    RUVIA_REQUIRED_FIELD(link_id, ruvia::uuid),
    RUVIA_REQUIRED_FIELD(connection_id, ruvia::uuid),
    RUVIA_REQUIRED_FIELD(protocol, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(source, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(occurred_at_ms, std::int64_t),
    RUVIA_REQUIRED_FIELD(data, ruvia::json_object),
    RUVIA_REQUIRED_FIELD(raw_payload_hex, ruvia::model_array<ruvia::model_string>),
    RUVIA_REQUIRED_FIELD(storage_policy, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(history_only, bool),
    RUVIA_OPTIONAL_FIELD(configuration_digest, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(journal_derived, bool),
    RUVIA_REQUIRED_FIELD(storage_interval, std::int64_t),
    RUVIA_REQUIRED_FIELD(sequence, ruvia::model_string)
);

} // namespace

void TelemetryProcessor::appendStoragePolicy(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, HistoryMessages messages, bool authoritativeDerivedHistory) {
    using Type = ruvia::db_data_type;
    bool needsChange = false;
    bool needsInterval = false;
    ruvia::model_array<HistoryInput> rows;
    rows.resize(messages.size());
    for (std::size_t index = 0; index < messages.size(); ++index) {
        const auto& parsed = *messages[index];
        const bool journalDerived = !authoritativeDerivedHistory && parsed.source == "derived" && !parsed.configurationDigest.empty();
        if (!parsed.historyOnly && !journalDerived) {
            needsChange |= parsed.storagePolicy == "change";
            needsInterval |= parsed.storageIntervalSeconds != 0;
        }
        auto& row = rows[index];
        row.set<"input_sequence">(static_cast<std::int64_t>(index))
            .set<"observed_at_ms">(parsed.observedAtMs)
            .set<"id">(ruvia::uuid{ parsed.messageId })
            .set<"device_id">(ruvia::uuid{ parsed.deviceId })
            .set<"link_id">(ruvia::uuid{ parsed.linkId })
            .set<"connection_id">(ruvia::uuid{ parsed.connectionId })
            .set<"protocol">(parsed.protocol)
            .set<"source">(parsed.source)
            .set<"occurred_at_ms">(parsed.occurredAtMs)
            .set<"data">(ruvia::json_object::parse(parsed.valuesJson).value())
            .set<"storage_policy">(parsed.storagePolicy)
            .set<"history_only">(parsed.historyOnly)
            .set<"journal_derived">(journalDerived)
            .set<"storage_interval">(parsed.storageIntervalSeconds)
            .set<"sequence">(parsed.sequence);
        if (!parsed.configurationDigest.empty()) {
            row.set<"configuration_digest">(parsed.configurationDigest);
        }
        auto& payloads = row.ensure<"raw_payload_hex">();
        payloads.reserve(parsed.rawPayloads.size());
        for (const auto& payload : parsed.rawPayloads) {
            payloads.emplace_back(ruvia::encode_upper_hex(std::as_bytes(std::span(payload))));
        }
    }

    // 整批只绑定一个参数；点位保留原始 JSON 数字，设备、时间和溯源字段只转换一次。
    const ruvia::pg_source_column columns[]{
        { "input_sequence", { Type::big_int } },
        { "observed_at_ms", { Type::big_int } },
        { "id", { Type::uuid } },
        { "device_id", { Type::uuid } },
        { "link_id", { Type::uuid } },
        { "connection_id", { Type::uuid } },
        { "protocol", { Type::text } },
        { "source", { Type::text } },
        { "occurred_at_ms", { Type::big_int } },
        { "data", { Type::jsonb } },
        { "raw_payload_hex", { Type::jsonb } },
        { "storage_policy", { Type::text } },
        { "history_only", { Type::boolean } },
        { "configuration_digest", { Type::text } },
        { "journal_derived", { Type::boolean } },
        { "storage_interval", { Type::big_int } },
        { "sequence", { Type::text } }
    };
    using Device = service::device::entities::DeviceEntity;
    const auto data = ruvia::db_expr::table_column("incoming", "data");
    ruvia::pg_query ordered;
    ordered.select({ ruvia::db_expr::star("incoming"), timestamp(ruvia::db_expr::table_column("incoming", "observed_at_ms")).as("report_time"), timestamp(ruvia::db_expr::table_column("incoming", "occurred_at_ms")).as("occurred_at"), ruvia::pg_expr::json_path_text(data, { "model", "id" }).cast(Type::uuid).as("model_id"), ruvia::pg_expr::json_get_text(data, "function_code").as("function_code") })
        .from_function(ruvia::db_expr::call("jsonb_to_recordset", { ruvia::db_expr::value(ruvia::to_json(rows)).cast(Type::jsonb) }), "incoming", { .columns_ = columns })
        .join(ruvia::pg_join_type::inner, Device::table_name(), "current_device", (Device::column<"id">("current_device").to_expr() == ruvia::db_expr::table_column("incoming", "device_id")) && ((Device::column<"link_id">("current_device").to_expr() == ruvia::db_expr::table_column("incoming", "link_id")) || ruvia::db_expr::table_column("incoming", "history_only").is_true()));
    // 展开一次，历史写入保留完整点位，变化判断复用解包值，最新值保留元数据。
    const auto emptyJson = ruvia::db_expr::value("{}").cast(Type::jsonb);
    const auto rawPoint = ruvia::db_expr::table_column("point", "value");
    const auto historyOnly = ruvia::db_expr::table_column("ordered", "history_only").is_true();
    const auto notJournal = ruvia::db_expr::table_column("ordered", "journal_derived").is_false();
    ruvia::pg_query incomingPoints;
    incomingPoints.select({ ruvia::db_expr::table_column("ordered", "input_sequence"), ruvia::db_expr::table_column("ordered", "device_id"), ruvia::db_expr::table_column("ordered", "report_time").as("observed_at"), ruvia::db_expr::table_column("ordered", "id").as("record_id"), ruvia::db_expr::table_column("ordered", "sequence"), ruvia::db_expr::table_column("ordered", "history_only"), ruvia::db_expr::table_column("point", "key").as("element_id"), rawPoint, unpackValue(rawPoint).as("point_value") })
        .from("ordered")
        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_each", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("ordered", "data"), "values"), emptyJson }) }), "point", {}, { .lateral_ = true });
    if (needsChange) {
        const ruvia::db_expr checkChange = notJournal && (ruvia::db_expr::table_column("ordered", "storage_policy") == "change");
        incomingPoints.add_select(checkChange.as("check_change"));
    }
    const ruvia::pg_cte_options materialized{ .materialization_ = ruvia::pg_materialization::materialized };
    auto builder = ruvia::pg_query_builder(persistedBuilder);
    builder.with("ordered", ordered.query(), materialized).with("incoming_points", incomingPoints.query(), materialized);

    ruvia::db_query policy;
    policy.from("ordered");
    auto policyAccepted = ruvia::db_expr::table_column("ordered", "storage_policy") == "report";
    if (needsChange) {
        // 只读取 change 涉及的点位基线；同一批的 report、实时派生观测仍可成为这些点位的前值。
        ruvia::db_query changeKeys;
        changeKeys.select({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("element_id") }).distinct().from("incoming_points").and_where(ruvia::db_expr::column("check_change")).and_where(ruvia::db_expr::column("history_only").is_false());
        ruvia::db_query timeline;
        timeline.select({ ruvia::db_expr::column("input_sequence"), ruvia::db_expr::column("device_id"), ruvia::db_expr::column("element_id"), ruvia::db_expr::column("observed_at"), ruvia::db_expr::column("record_id"), ruvia::db_expr::column("point_value"), ruvia::db_expr::value(false).cast(Type::boolean).as("baseline") })
            .from("incoming_points")
            .join_using(ruvia::db_join_type::inner, "change_keys", { "device_id", "element_id" })
            .and_where(ruvia::db_expr::column("history_only").is_false());
        ruvia::db_query baseline;
        baseline.select({ (ruvia::db_expr::null()).cast(Type::big_int), service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"device_id">("latest").to_expr(), service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"element_id">("latest").to_expr(), service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"observed_at">("latest").to_expr(), service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"record_id">("latest").to_expr(), unpackValue(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">("latest").to_expr()), (ruvia::db_expr::value(true)).cast(Type::boolean) })
            .from(service::telemetry::latest::persistence::DeviceLatestValueEntity::table_name(), "latest")
            .join_using(ruvia::db_join_type::inner, "change_keys", { latest::persistence::DeviceLatestValueEntity::column<"device_id">().name(), latest::persistence::DeviceLatestValueEntity::column<"element_id">().name() });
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
        builder.with("change_keys", changeKeys, materialized).with("point_timeline", timeline).with("point_lagged", pointLagged).with("point_changes", changes);
        policy.join_using(ruvia::db_join_type::left, "point_changes", { "input_sequence" });
        policyAccepted.or_where((ruvia::db_expr::table_column("ordered", "storage_policy") == "change") && ruvia::db_expr::table_column("point_changes", "changed").is_true());
    }
    // 存储流：平台派生样本为 derived，其余按样本模型（主协议或附加 ExternalIO 方案）区分，无模型为 device。
    const auto modelStream = ruvia::db_expr::table_column("ordered", "model_id").cast(Type::text);
    const auto stream = ruvia::db_expr::case_when({ { ruvia::db_expr::table_column("ordered", "source") == "derived", (ruvia::db_expr::value("derived")).cast(Type::text) } }, ruvia::db_expr::coalesce({ modelStream, (ruvia::db_expr::value("device")).cast(Type::text) }));
    // 策略和历史行不携带完整样本，避免每个物化阶段重复拷贝点位 JSON。
    selectColumns(policy, { "input_sequence", "report_time", "id", "device_id", "link_id", "connection_id", "protocol", "source", "occurred_at", "raw_payload_hex", "history_only", "configuration_digest", "journal_derived", "storage_interval", "model_id", "function_code" }, "ordered");
    policy.add_select(stream.as("stream"));
    if (!needsInterval) {
        // 不限间隔时无需读取锚点或递归；两条路径统一按实际通过的历史推进锚点。
        const ruvia::db_expr accepted = historyOnly || (notJournal && policyAccepted);
        policy.add_select(accepted.as("accepted"));
        builder.with("filtered", policy, materialized);
        return;
    }
    policy.add_select(ruvia::db_expr(policyAccepted).as("policy_accepted"));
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
    builder.with("policy", policy, materialized).with("storage_candidates", candidates, materialized).with("storage_scan", scan, { .recursive_ = true }).with("filtered", filtered, materialized);
}

void TelemetryProcessor::appendHistoryWrites(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, ruvia::db_write_query_builder<service::device::entities::DeviceDataAcquisitionEntity>& insertedAcqBuilder, ruvia::db_write_query_builder<service::device::entities::DeviceDataEntity>& insertedBuilder, ruvia::db_write_query_builder<persistence::DeviceDataStorageStateEntity>& storedAnchorsBuilder) {
    using Type = ruvia::db_data_type;
    using StorageState = service::telemetry::persistence::DeviceDataStorageStateEntity;
    using Acquisition = service::device::entities::DeviceDataAcquisitionEntity;
    using Data = service::device::entities::DeviceDataEntity;

    const auto modelIdExpr = ruvia::db_expr::table_column("filtered", "model_id");
    const auto functionCodeExpr = ruvia::db_expr::table_column("filtered", "function_code");

    // 原始帧补投可和首份样本落在同批。每个冲突键只提交一次，优先保留第一份非空帧。
    ruvia::pg_query acquisitionRows;
    acquisitionRows
        .select({ ruvia::db_expr::table_column("filtered", "id"), ruvia::db_expr::table_column("filtered", "report_time"), ruvia::db_expr::table_column("filtered", "device_id"), ruvia::db_expr::table_column("filtered", "link_id"), ruvia::db_expr::table_column("filtered", "connection_id"), ruvia::db_expr::table_column("filtered", "protocol"), ruvia::db_expr::table_column("filtered", "source"), ruvia::db_expr::table_column("filtered", "occurred_at"), functionCodeExpr, ruvia::db_expr::table_column("filtered", "raw_payload_hex"), modelIdExpr, ruvia::db_expr::table_column("filtered", "configuration_digest") })
        .distinct_on({ ruvia::db_expr::column("id"), ruvia::db_expr::column("report_time") })
        .from("filtered")
        .and_where(ruvia::db_expr::table_column("filtered", "accepted"))
        .and_where(ruvia::db_expr::table_column("filtered", "journal_derived").is_false())
        .add_order_by(ruvia::db_expr::column("id"))
        .add_order_by(ruvia::db_expr::column("report_time"))
        .add_order_by(ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::column("raw_payload_hex") }) > 0, ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::column("input_sequence"));
    const std::array<std::string_view, 12> insertedAcqColumns{ Acquisition::column<"id">().name(), Acquisition::column<"report_time">().name(), Acquisition::column<"device_id">().name(), Acquisition::column<"link_id">().name(), Acquisition::column<"connection_id">().name(), Acquisition::column<"protocol">().name(), Acquisition::column<"source">().name(), Acquisition::column<"occurred_at">().name(), Acquisition::column<"function_code">().name(), Acquisition::column<"raw_payload_hex">().name(), Acquisition::column<"model_id">().name(), Acquisition::column<"configuration_digest">().name() };
    const std::array<ruvia::borrowed_text, 2> acqConflictTarget{ { Acquisition::column<"id">().name(), Acquisition::column<"report_time">().name() } };
    const std::array<ruvia::db_assignment, 1> acqConflictUpdates{ { Acquisition::column<"raw_payload_hex">().set_excluded() } };
    const auto acqNeedsRawPayload = (ruvia::db_expr::call("jsonb_array_length", { Acquisition::column<"raw_payload_hex">().to_expr() }) == ruvia::db_expr::value(std::int64_t{ 0 })) && (ruvia::db_expr::call("jsonb_array_length", { Acquisition::column<"raw_payload_hex">().excluded() }) > ruvia::db_expr::value(std::int64_t{ 0 }));
    insertedAcqBuilder.insert_from(insertedAcqColumns, acquisitionRows).on_conflict({ .conflict_target_ = acqConflictTarget, .update_set_ = acqConflictUpdates, .update_where_ = acqNeedsRawPayload });

    const auto rawPoint = ruvia::db_expr::table_column("point", "value");
    const auto pointVal = ruvia::db_expr::table_column("point", "point_value");
    const auto valJsonType = ruvia::db_expr::call("jsonb_typeof", { pointVal });
    const auto rawValueType = ruvia::pg_expr::json_get_text(rawPoint, "value_type");
    const auto inferredType = ruvia::db_expr::case_when(
        { { ruvia::pg_expr::json_text_equals(rawPoint, "type", "JPEG"), ruvia::db_expr::value("media") },
          { (valJsonType == "object") || (valJsonType == "array"), ruvia::db_expr::value("json") } },
        valJsonType
    );
    const auto pointName = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(rawPoint, "name"), ruvia::db_expr::table_column("point", "element_id") });
    const auto pointUnit = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(rawPoint, "unit"), ruvia::db_expr::value("") });
    // 显式 json 类型保留 JSON 字面量；空路径取其余标量的原始文本，不经 double 或 JSON 对象重建。
    const auto pointText = ruvia::db_expr::case_when({ { rawValueType == "json", pointVal.cast(Type::text) } }, ruvia::pg_expr::json_path_text(pointVal, {}));

    // JSONB 数字是 numeric。scale 为零才是整数；NULL 表示非整数，false 表示需原文保存的超范围整数。
    const auto number = pointVal.cast(Type::numeric);
    const auto noInteger = ruvia::db_expr::null().cast(Type::boolean);
    const ruvia::db_expr inRange = (number >= ruvia::db_expr::value("-9223372036854775808").cast(Type::numeric)) && (number <= ruvia::db_expr::value("9223372036854775807").cast(Type::numeric));
    const auto fitsBigInt = ruvia::db_expr::case_when(
        { { valJsonType == "number", ruvia::db_expr::case_when({ { ruvia::db_expr::call("scale", { number }) == ruvia::db_expr::value(0), inRange } }, noInteger) } },
        noInteger
    );

    // 只转换已接受的点位；物化一次，避免每个目标列重复展开类型推断、数值边界和文本提取。
    ruvia::db_query historyValues;
    historyValues.select({ ruvia::db_expr::table_column("filtered", "report_time"), ruvia::db_expr::table_column("filtered", "id").as("acquisition_id"), ruvia::db_expr::table_column("filtered", "device_id"), ruvia::db_expr::table_column("point", "element_id").as("point_id"), ruvia::db_expr::table_column("filtered", "link_id"), ruvia::db_expr::table_column("filtered", "connection_id"), ruvia::db_expr::table_column("filtered", "protocol"), ruvia::db_expr::table_column("filtered", "source"), ruvia::db_expr::table_column("filtered", "occurred_at"), modelIdExpr.as("model_id"), ruvia::db_expr::table_column("filtered", "configuration_digest"), functionCodeExpr.as("function_code"), pointName.as("point_name"), pointUnit.as("unit"), ruvia::db_expr::coalesce({ rawValueType, inferredType }).as("value_type"), ruvia::pg_expr::json_get_text(rawPoint, "quality").as("quality"), valJsonType.as("json_type"), pointText.as("point_text"), fitsBigInt.as("fits_bigint") })
        .from("filtered")
        .join_using(ruvia::db_join_type::inner, "incoming_points", "point", { "input_sequence" })
        .and_where(ruvia::db_expr::table_column("filtered", "accepted"))
        .and_where(ruvia::db_expr::table_column("filtered", "journal_derived").is_false());

    const auto valueType = ruvia::db_expr::column("value_type");
    const auto text = ruvia::db_expr::column("point_text");
    const auto jsonType = ruvia::db_expr::column("json_type");
    const auto fits = ruvia::db_expr::column("fits_bigint");
    const auto isNumber = valueType == "number";
    const auto pointQuality = ruvia::db_expr::coalesce({ ruvia::db_expr::column("quality"), ruvia::db_expr::case_when({ { valueType == "null", ruvia::db_expr::value("missing") } }, ruvia::db_expr::value("good")) });
    const auto valueInt = ruvia::db_expr::case_when({ { isNumber && fits.is_true(), text.cast(Type::big_int) } }, ruvia::db_expr::null().cast(Type::big_int));
    const auto valueDouble = ruvia::db_expr::case_when({ { isNumber && (jsonType == "number"), text.cast(Type::double_) } }, ruvia::db_expr::null().cast(Type::double_));
    const auto valueBool = ruvia::db_expr::case_when({ { (valueType == "boolean") && (jsonType == "boolean"), text.cast(Type::boolean) } }, ruvia::db_expr::null().cast(Type::boolean));
    const auto valueText = ruvia::db_expr::case_when(
        { { (valueType == "string") || (valueType == "media") || (valueType == "json") || (isNumber && fits.is_false()), text } },
        ruvia::db_expr::null().cast(Type::text)
    );
    ruvia::db_query pointRows;
    selectColumns(pointRows, { "report_time", "acquisition_id", "device_id", "point_id", "link_id", "connection_id", "protocol", "source", "occurred_at", "model_id", "configuration_digest", "function_code", "point_name", "unit", "value_type" });
    pointRows.add_select(pointQuality).add_select(valueInt).add_select(valueDouble).add_select(valueBool).add_select(valueText).from("history_values");

    const std::array<std::string_view, 20> insertedColumns{ Data::column<"report_time">().name(), Data::column<"acquisition_id">().name(), Data::column<"device_id">().name(), Data::column<"point_id">().name(), Data::column<"link_id">().name(), Data::column<"connection_id">().name(), Data::column<"protocol">().name(), Data::column<"source">().name(), Data::column<"occurred_at">().name(), Data::column<"model_id">().name(), Data::column<"configuration_digest">().name(), Data::column<"function_code">().name(), Data::column<"point_name">().name(), Data::column<"unit">().name(), Data::column<"value_type">().name(), Data::column<"quality">().name(), Data::column<"value_int">().name(), Data::column<"value_double">().name(), Data::column<"value_bool">().name(), Data::column<"value_text">().name() };
    const std::array<ruvia::borrowed_text, 4> sourceColumns3{ { Data::column<"device_id">().name(), Data::column<"point_id">().name(), Data::column<"report_time">().name(), Data::column<"acquisition_id">().name() } };
    insertedBuilder.insert_from(insertedColumns, pointRows).on_conflict({ .conflict_target_ = sourceColumns3, .do_nothing_ = true });
    ruvia::db_query anchors;
    anchors.select({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("stream"), (ruvia::db_expr::max)(ruvia::db_expr::column("report_time")) })
        .from("filtered")
        .and_where(ruvia::db_expr::column("accepted"))
        .and_where(ruvia::db_expr::column("history_only").is_false())
        .and_where(ruvia::db_expr::column("journal_derived").is_false())
        .group_by({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("stream") });
    const std::array<std::string_view, 3> anchorColumns{ StorageState::column<"device_id">().name(), StorageState::column<"stream">().name(), StorageState::column<"last_stored_at">().name() };
    const std::array<ruvia::borrowed_text, 2> anchorKeys{ { StorageState::column<"device_id">().name(), StorageState::column<"stream">().name() } };
    const std::array<ruvia::db_assignment, 1> anchorUpdates{ { StorageState::column<"last_stored_at">().set_excluded() } };

    storedAnchorsBuilder.insert_from(anchorColumns, anchors).on_conflict({ .conflict_target_ = anchorKeys, .update_set_ = anchorUpdates, .update_where_ = StorageState::column<"last_stored_at">().excluded() > StorageState::column<"last_stored_at">().to_expr() });
    ruvia::pg_query_builder(persistedBuilder).with("history_values", historyValues, { .materialization_ = ruvia::pg_materialization::materialized }).with("inserted_acquisitions", insertedAcqBuilder.query()).with("inserted", insertedBuilder.query()).with("storage_anchors", storedAnchorsBuilder.query());
}

void TelemetryProcessor::appendLatestWrites(ruvia::db_query_builder<service::device::entities::DeviceDataEntity>& persistedBuilder, ruvia::db_write_query_builder<latest::persistence::DeviceLatestValueEntity>& latestValuesBuilder, ruvia::db_write_query_builder<persistence::DeviceDataIngestStateEntity>& stateUpdatedBuilder) {
    ruvia::db_query newObserved;

    const std::array<ruvia::db_expr, 1> windowPartition4{ { ruvia::db_expr::table_column("incoming", "device_id") } };
    const std::array<ruvia::db_order_term, 2> windowOrder5{ { { ruvia::db_expr::table_column("incoming", "report_time"), ruvia::order_direction::desc }, { ruvia::db_expr::table_column("incoming", "id"), ruvia::order_direction::desc } } };
    const ruvia::db_window_options newestOrder{ .partition_by_ = windowPartition4,
                                                .order_by_ = windowOrder5 };
    const auto previousData = ruvia::db_expr::call("lead", { ruvia::db_expr::table_column("incoming", "data") }).over(newestOrder);
    newObserved.select({ ruvia::db_expr::table_column("incoming", "device_id"), ruvia::db_expr::table_column("incoming", "report_time").as("last_observed_at"), ruvia::db_expr::table_column("incoming", "id").as("last_observed_id"), ruvia::db_expr::table_column("incoming", "data").as("last_data"), ruvia::db_expr::coalesce({ previousData, ruvia::db_expr::table_column("states", "last_data") }).as("previous_data"), ruvia::db_expr::call("row_number").over(newestOrder).as("newest") })
        .from("ordered", "incoming")
        .and_where(ruvia::db_expr::table_column("incoming", "history_only").is_false())
        .join_using(ruvia::db_join_type::inner, persistence::DeviceDataIngestStateEntity::table_name(), "states", { "device_id" })
        .and_where(ruvia::db_expr::table_column("states", "last_observed_at").is_null() || ruvia::db_tuple({ ruvia::db_expr::table_column("incoming", "report_time"), ruvia::db_expr::table_column("incoming", "id") }) > ruvia::db_tuple({ ruvia::db_expr::table_column("states", "last_observed_at"), ruvia::db_expr::table_column("states", "last_observed_id") }));
    ruvia::db_query observed;
    observed.select(ruvia::db_expr::star("new_observed")).from("new_observed").and_where(ruvia::db_expr::column("newest") == ruvia::db_expr::value(1));
    ruvia::pg_query latestElements;
    latestElements.select({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("element_id"), ruvia::db_expr::column("value"), ruvia::db_expr::column("observed_at"), ruvia::db_expr::column("sequence"), ruvia::db_expr::column("record_id") })
        .distinct_on({ ruvia::db_expr::column("device_id"), ruvia::db_expr::column("element_id") })
        .from("incoming_points")
        .and_where(ruvia::db_expr::column("history_only").is_false())
        .add_order_by(ruvia::db_expr::column("device_id"))
        .add_order_by(ruvia::db_expr::column("element_id"))
        .add_order_by(ruvia::db_expr::column("observed_at"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::column("sequence"), ruvia::order_direction::desc)
        .add_order_by(ruvia::db_expr::column("record_id"), ruvia::order_direction::desc);
    ruvia::db_query latestRows;
    selectColumns(latestRows, { "device_id", "element_id", "value", "observed_at", "sequence", "record_id" });
    latestRows.add_select(ruvia::db_expr::now()).from("latest_elements");
    using Latest = service::telemetry::latest::persistence::DeviceLatestValueEntity;
    const std::array<std::string_view, 7> latestValuesColumns{ Latest::column<"device_id">().name(), Latest::column<"element_id">().name(), Latest::column<"value">().name(), Latest::column<"observed_at">().name(), Latest::column<"sequence">().name(), Latest::column<"record_id">().name(), Latest::column<"updated_at">().name() };

    const std::array<ruvia::borrowed_text, 2> sourceColumns6{ { Latest::column<"device_id">().name(), Latest::column<"element_id">().name() } };
    const std::array<ruvia::db_assignment, 5> conflictUpdates7{ { Latest::column<"value">().set_excluded(), Latest::column<"observed_at">().set_excluded(), Latest::column<"sequence">().set_excluded(), Latest::column<"record_id">().set_excluded(), Latest::column<"updated_at">().set_now() } };

    latestValuesBuilder.insert_from(latestValuesColumns, latestRows).on_conflict({ .conflict_target_ = sourceColumns6, .update_set_ = conflictUpdates7, .update_where_ = ruvia::db_tuple({ Latest::column<"observed_at">().excluded(), Latest::column<"sequence">().excluded(), Latest::column<"record_id">().excluded() }) > ruvia::db_tuple({ Latest::column<"observed_at">().to_expr(), Latest::column<"sequence">().to_expr(), Latest::column<"record_id">().to_expr() }) });
    // 仅更新有更新观测的设备。历史和锚点的写 CTE 独立执行，不依赖状态更新是否命中。
    using State = persistence::DeviceDataIngestStateEntity;
    stateUpdatedBuilder.set(State::column<"last_observed_at">().set(ruvia::db_expr::table_column("observed", "last_observed_at")))
        .set(State::column<"last_observed_id">().set(ruvia::db_expr::table_column("observed", "last_observed_id")))
        .set(State::column<"last_data">().set(ruvia::db_expr::table_column("observed", "last_data")))
        .set(State::column<"previous_data">().set(ruvia::db_expr::table_column("observed", "previous_data")))
        .set(State::column<"updated_at">().set_now());
    ruvia::pg_write_query_builder(stateUpdatedBuilder).update_from_cte("observed_summary", "observed").builder().and_where(State::column<"device_id">("state").to_expr() == ruvia::db_expr::table_column("observed", "device_id"));
    // 写 CTE 均执行到完成，无需为每个最新点位生成 RETURNING 结果。
    ruvia::pg_query_builder(persistedBuilder).with("new_observed", newObserved).with("observed_summary", observed).with("latest_elements", latestElements.query()).with("latest_values", latestValuesBuilder.query()).with("state_updated", stateUpdatedBuilder.query()).builder().select({ { "sample_count", ruvia::db_expr::count() } }).from_cte("ordered");
}

ruvia::task<void> TelemetryProcessor::persistTransaction(ruvia::db_transaction& transaction, HistoryMessages messages, std::span<const std::string_view> deviceIds, bool authoritativeDerivedHistory) {
    using Type = ruvia::db_data_type;
    using State = persistence::DeviceDataIngestStateEntity;
    ruvia::model_array<ruvia::uuid> ids;
    ids.reserve(deviceIds.size());
    for (const auto deviceId : deviceIds) {
        ids.emplace_back(deviceId);
    }
    // 与边缘回放和其他实例共用设备锁。按 UUID 顺序取锁，锁定后才为下一条语句取得基线快照。
    const auto deviceId = ruvia::db_expr::column("value").cast(Type::uuid);
    const auto lockKey = ruvia::db_expr::call("hashtextextended", { deviceId.cast(Type::text), ruvia::db_expr::value(message::lock::kTelemetryDeviceSeed).cast(Type::big_int) });
    const ruvia::pg_source_column idColumn[]{ { "value" } };
    ruvia::pg_query locks;
    locks.select({ deviceId.as("device_id"), ruvia::db_expr::call("pg_advisory_xact_lock", { lockKey }).as("acquired_lock") })
        .from_function(ruvia::db_expr::call("jsonb_array_elements_text", { ruvia::db_expr::value(ruvia::to_json(ids)).cast(Type::jsonb) }), "requested", { .columns_ = idColumn })
        .add_order_by(deviceId);
    ruvia::db_query deviceRows;
    deviceRows.select(ruvia::db_expr::column("device_id")).from("locked");
    const std::array<ruvia::borrowed_text, 1> target{ State::column<"device_id">().name() };
    auto seedBuilder = transaction.repository<State>().insert_builder();
    seedBuilder.with("locked", locks.query()).insert_from({ State::column<"device_id">().name() }, deviceRows).on_conflict({ .conflict_target_ = target, .do_nothing_ = true });
    auto pipeline = transaction.pipeline();
    pipeline.execute(seedBuilder.query());
    {
        const auto persisted = persistenceQuery(transaction, messages, authoritativeDerivedHistory);
        pipeline.query(persisted.query());
    }
    (void)co_await pipeline.flush();
}

ruvia::task<void> TelemetryProcessor::persistSnapshotDerived(ruvia::web_worker_context&, ruvia::db_transaction& transaction, std::string_view nodeId, std::string_view digest, std::string_view deviceId, const std::vector<message::ParsedDeviceMessage>& messages, bool replace, std::optional<std::int64_t> lowerBoundMs) {
    using Data = service::device::entities::DeviceDataEntity;
    using Acquisition = service::device::entities::DeviceDataAcquisitionEntity;
    if (replace) {
        auto removeData = transaction.template repository<Data>().delete_builder();
        removeData.where(((Data::column<"connection_id">() == nodeId) && (Data::column<"device_id">() == deviceId) && (Data::column<"configuration_digest">() == digest) && (Data::column<"source">() == "derived")));
        if (lowerBoundMs) {
            removeData.and_where(Data::column<"report_time">().to_expr() >= timestamp(ruvia::db_expr::value(*lowerBoundMs)));
        }
        (void)co_await removeData.execute();
        auto removeAcquisition = transaction.template repository<Acquisition>().delete_builder();
        removeAcquisition.where(((Acquisition::column<"connection_id">() == nodeId) && (Acquisition::column<"device_id">() == deviceId) && (Acquisition::column<"configuration_digest">() == digest) && (Acquisition::column<"source">() == "derived")));
        if (lowerBoundMs) {
            removeAcquisition.and_where(Acquisition::column<"report_time">().to_expr() >= timestamp(ruvia::db_expr::value(*lowerBoundMs)));
        }
        (void)co_await removeAcquisition.execute();
    }
    // 派生重放只分语句，始终与调用方的日志、检查点及历史替换共享事务。
    constexpr std::size_t batchSize = 128;
    std::array<const message::ParsedDeviceMessage*, batchSize> batch;
    for (std::size_t offset = 0; offset < messages.size(); offset += batchSize) {
        const auto count = (std::min)(batchSize, messages.size() - offset);
        for (std::size_t i = 0; i < count; ++i) {
            batch[i] = &messages[offset + i];
        }
        co_await persistTransaction(transaction, HistoryMessages{ batch }.first(count), std::span{ &deviceId, 1 }, true);
    }
}

ruvia::task<void> TelemetryProcessor::persist(ruvia::web_worker_context& context, const std::vector<message::ParsedDeviceMessage>& messages) {
    struct Device {
        std::vector<const message::ParsedDeviceMessage*> samples;
        bool commitLast = false;
        bool notify = false;
    };

    // 与 PostgreSQL 的 UUID 比较一致；同一设备即使大小写不同也只加一次锁，样本保留流内顺序。
    std::map<ruvia::uuid, Device> devices;
    for (const auto& sample : messages) {
        auto& device = devices[ruvia::uuid{ sample.deviceId }];
        device.samples.push_back(&sample);
        device.notify |= sample.source != "derived" || sample.configurationDigest.empty();
        // change 被过滤的观测没有历史行，重试时基线可能已改变。report 的间隔锚点只前进，
        // 但带纪元的样本重试时可能转为绕过间隔的 history_only。两类设备整体留给最后一个事务。
        device.commitLast |= !sample.historyOnly && (sample.storagePolicy == "change" || (sample.storageIntervalSeconds != 0 && !sample.configurationDigest.empty()));
    }

    const auto redis = ruvia::redis(context);
    const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
    std::vector<const message::ParsedDeviceMessage*> batch;
    std::vector<std::string_view> deviceIds;
    std::vector<std::string> notifications;
    batch.reserve(messages.size());
    deviceIds.reserve(devices.size());
    notifications.reserve(devices.size());
    // 消费者每批最多 256 条，按是否可独立重放分至多两个事务，不再按设备数切碎。
    for (const bool commitLast : { false, true }) {
        batch.clear();
        deviceIds.clear();
        notifications.clear();
        for (const auto& [id, device] : devices) {
            if (device.commitLast != commitLast) {
                continue;
            }
            batch.insert(batch.end(), device.samples.begin(), device.samples.end());
            deviceIds.emplace_back(device.samples.front()->deviceId);
            if (device.notify) {
                notifications.push_back(id.to_string());
            }
        }
        if (batch.empty()) {
            continue;
        }
        co_await ruvia::db(context).in_transaction([&batch, &deviceIds](ruvia::db_transaction& transaction) {
            return persistTransaction(transaction, batch, deviceIds);
        });
        if (!notifications.empty()) {
            co_await service::live::publish(redis, scope, message::live::topic::kDeviceHistory, notifications);
        }
    }
}

ruvia::task<void> TelemetryProcessor::apply(ruvia::web_worker_context& context, Consumer consumer, const std::vector<message::StreamMessage>& messages) {
    std::vector<message::ParsedDeviceMessage> parsedMessages;
    parsedMessages.reserve(messages.size());
    for (const auto& message : messages) {
        auto parsed = message::parsedFrom(message);
        const auto version = message.get("partition_version");
        if (version.empty() || version.size() > 10) {
            throw std::runtime_error("invalid telemetry version");
        }
        parsed.sequence = "v4:" + std::string(10 - version.size(), '0') + std::string(version) + ":" + contract::streamSequence(message.id);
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
    if (consumer == Consumer::History) {
        co_await persist(context, parsedMessages);
        co_return;
    }
    const auto redis = ruvia::redis(context);
    const auto& scope = context.worker_state<std::optional<common::WorkerIdentity>>().value().channels;
    if (consumer == Consumer::Latest) {
        co_await latest::update(redis, scope, parsedMessages);
    } else {
        co_await service::access::event::publishMany(redis, scope, parsedMessages);
    }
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
