#include "service/features/alert/alert.processor.h"

#include <algorithm>
#include <memory>
#include <span>

#include <ruvia/db_installer.h>
#include <ruvia/model_json.h>
#include <ruvia/stop_token.h>

#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/types/uuid.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/ingest/telemetry.protocol.h"
#include "service/features/live/live.processor.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/device/device.tables.entity.h"

namespace service::alert {

namespace {

using Sample = service::message::ParsedDeviceMessage;

struct InputAdvance {
    const Sample* latest;
    const Sample* previous{ nullptr };
};

RUVIA_MODEL(
    AlertInput,
    RUVIA_REQUIRED_FIELD(input_sequence, std::int64_t),
    RUVIA_REQUIRED_FIELD(message_id, ruvia::uuid),
    RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid),
    RUVIA_REQUIRED_FIELD(data, ruvia::json_object),
    RUVIA_REQUIRED_FIELD(observed_at_ms, std::int64_t),
    RUVIA_OPTIONAL_FIELD(previous_data, ruvia::json_object),
    RUVIA_OPTIONAL_FIELD(previous_at_ms, std::int64_t),
    RUVIA_OPTIONAL_FIELD(previous_id, ruvia::uuid)
);

RUVIA_MODEL(
    RuleInputRow,
    RUVIA_REQUIRED_FIELD(rule_id, ruvia::uuid),
    RUVIA_REQUIRED_FIELD(matched, bool),
    RUVIA_REQUIRED_FIELD(record_id, ruvia::uuid),
    RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid),
    RUVIA_REQUIRED_FIELD(severity, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(message, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(detail, ruvia::json_object),
    RUVIA_REQUIRED_FIELD(silence_duration, std::int64_t),
    RUVIA_REQUIRED_FIELD(recovery_condition, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(recovery_wait_seconds, std::int64_t),
    RUVIA_REQUIRED_FIELD(rule_name, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(device_code, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(occurred_at_ms, std::int64_t)
);

template <typename Row>
ruvia::db_query recordset(const ruvia::model_array<Row>& rows, std::span<const ruvia::pg_source_column> columns) {
    ruvia::pg_query query;
    query.select(ruvia::db_expr::star("batch"))
        .from_function(ruvia::db_expr::call("jsonb_to_recordset", { ruvia::db_expr::value(ruvia::to_json(rows)).cast(ruvia::db_data_type::jsonb) }), "batch", { .columns_ = columns });
    return std::move(query).take_query();
}

ruvia::db_query sampleRows(std::size_t count, auto inputAt) {
    using Type = ruvia::db_data_type;
    const ruvia::pg_source_column columns[]{
        { "input_sequence", { Type::big_int } },
        { "message_id", { Type::uuid } },
        { "device_id", { Type::uuid } },
        { "data", { Type::jsonb } },
        { "observed_at_ms", { Type::big_int } },
        { "previous_data", { Type::jsonb } },
        { "previous_at_ms", { Type::big_int } },
        { "previous_id", { Type::uuid } }
    };
    ruvia::model_array<AlertInput> rows;
    rows.resize(count);
    for (std::size_t index = 0; index < count; ++index) {
        const InputAdvance input = inputAt(index);
        const auto* latest = input.latest;
        auto& row = rows[index];
        row.set<"input_sequence">(static_cast<std::int64_t>(index))
            .set<"message_id">(ruvia::uuid{ latest->messageId })
            .set<"device_id">(ruvia::uuid{ latest->deviceId })
            .set<"data">(ruvia::json_object::parse(latest->valuesJson).value())
            .set<"observed_at_ms">(latest->observedAtMs);
        if (const auto* previous = input.previous) {
            row.set<"previous_data">(ruvia::json_object::parse(previous->valuesJson).value())
                .set<"previous_at_ms">(previous->observedAtMs)
                .set<"previous_id">(ruvia::uuid{ previous->messageId });
        }
    }
    return recordset(rows, columns);
}

} // namespace

#ifdef IOT_ENGINE_TESTING
std::string AlertEvaluator::evaluationTailForTest() {
    ruvia::db_query query;
    appendEvaluation(query);
    const auto statement = query.compile(ruvia::db_driver::postgresql, ruvia::db_parameter_mode::literal);
    return std::string(statement.sql());
}
#endif

void AlertEvaluator::appendEvaluation(Query& query) {
    using Rule = service::alert::entities::AlertRuleEntity;
    Query numbers;
    const auto duration = conditionText("duration");
    const auto threshold = conditionText("value");
    const auto rate = conditionText("changeRate");
    const auto bit = conditionText("bitIndex");
    numbers.select({ (ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(duration, "^[0-9]{1,10}$"), (ruvia::db_expr::least({ ruvia::db_expr::greatest({ (duration).cast(Type::big_int), ruvia::db_expr::value(1) }), ruvia::db_expr::value(86400) })).cast(Type::integer) } })).as("duration_seconds"), (ruvia::db_expr::case_when({ { (ruvia::db_expr::call("length", { ruvia::db_expr::coalesce({ threshold, ruvia::db_expr::value("") }) }) <= 64) && ruvia::pg_expr::regex(threshold, "^-?[0-9]+([.][0-9]+)?$"), (threshold).cast(Type::numeric) } })).as("threshold_value"), (ruvia::db_expr::case_when({ { rate.is_null() || (rate == ""), (ruvia::db_expr::value(0)).cast(Type::numeric) }, { (ruvia::db_expr::call("length", { rate }) <= 64) && ruvia::pg_expr::regex(rate, "^[0-9]+([.][0-9]+)?$"), (rate).cast(Type::numeric) } })).as("change_rate"), (ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(bit, "^([0-9]|[1-5][0-9]|6[0-2])$"), (bit).cast(Type::integer) } })).as("bit_index") });
    Query current;
    const auto raw = sampleValue("data");
    const auto hasBit = ruvia::pg_expr::json_has_key(ruvia::db_expr::table_column("condition", "value"), "bitIndex");
    const auto validBit = (hasBit && ruvia::db_expr::table_column("condition_number", "bit_index").is_not_null()) && ruvia::pg_expr::regex(raw, "^-?[0-9]+$");
    current.select({ (ruvia::db_expr::case_when({ { validBit, (ruvia::db_expr::call("int8shr", { (raw).cast(Type::big_int), ruvia::db_expr::table_column("condition_number", "bit_index") }) & (ruvia::db_expr::value(1)).cast(Type::big_int)).cast(Type::text) }, { hasBit, ruvia::db_expr::null() } }, raw)).as("text_value"), (ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(raw, "^-?[0-9]+([.][0-9]+)?$"), (raw).cast(Type::numeric) } })).as("numeric_value") });
    Query previous;
    const auto priorRaw = sampleValue("previous_data");
    previous.select((ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(priorRaw, "^-?[0-9]+([.][0-9]+)?$"), (priorRaw).cast(Type::numeric) } })).as("numeric_value"));
    ruvia::pg_query conditions;
    const auto numeric = ruvia::db_expr::table_column("current_value", "numeric_value");
    const auto priorNumeric = ruvia::db_expr::table_column("previous_value", "numeric_value");
    const auto expected = ruvia::db_expr::table_column("condition_number", "threshold_value");
    const auto changeRate = ruvia::db_expr::table_column("condition_number", "change_rate");
    std::vector<ruvia::db_case_branch> thresholdCases;
    const auto condition = ruvia::db_expr::table_column("condition", "value");
    for (const auto& [name, op] : std::array<std::pair<std::string_view, Op>, 4>{ { { ">", Op::greater }, { ">=", Op::greater_equal }, { "<", Op::less }, { "<=", Op::less_equal } } }) {
        thresholdCases.push_back({ ruvia::pg_expr::json_text_equals(condition, "operator", name), ruvia::db_expr::coalesce({ ruvia::db_expr::binary(numeric, op, expected), ruvia::db_expr::value(false) }) });
    }
    for (const auto& [name, op] : std::array<std::pair<std::string_view, Op>, 2>{ { { "==", Op::equal }, { "!=", Op::not_equal } } }) {
        thresholdCases.push_back({ ruvia::pg_expr::json_text_equals(condition, "operator", name), ruvia::db_expr::binary(ruvia::db_expr::table_column("current_value", "text_value"), op, conditionText("value")) });
    }
    const auto delta = ruvia::db_expr::call("abs", { ((numeric - priorNumeric) / priorNumeric) * 100 }) >= changeRate;
    const auto missingRate = (priorNumeric.is_null() || (priorNumeric == 0)) || (numeric.is_null() || changeRate.is_null());
    const auto direction = ruvia::db_expr::coalesce({ conditionText("changeDirection"), ruvia::db_expr::value("any") });
    const auto rateMatched = ruvia::db_expr::case_when({ { missingRate, ruvia::db_expr::value(false) }, { direction == "rise", (numeric > priorNumeric) && delta }, { direction == "fall", (numeric < priorNumeric) && delta } }, delta);
    const auto offline = ruvia::db_expr::table_column("samples", "observed_at").is_null() || (ruvia::db_expr::table_column("samples", "observed_at") < (ruvia::db_expr::now() - (ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("condition_number", "duration_seconds"), ruvia::db_expr::value(300) }) * ruvia::pg_expr::interval("1 second"))));
    const std::array<ruvia::pg_source_column, 1> sourceColumns12{ { { .name_ = "value" } } };
    // 每个样本、规则只聚合布尔值，不将整份样本 JSON 加入分组键。
    conditions.select({ ruvia::db_expr::table_column("samples", "input_sequence"), Rule::column<"id">("samples").to_expr(), Rule::column<"logic">("samples").to_expr(), (ruvia::db_expr::case_when({ { ruvia::pg_expr::json_text_equals(condition, "type", "offline"), offline }, { ruvia::pg_expr::json_text_equals(condition, "type", "threshold"), ruvia::db_expr::case_when(thresholdCases, ruvia::db_expr::value(false)) }, { ruvia::pg_expr::json_text_equals(condition, "type", "rate_of_change"), rateMatched } }, ruvia::db_expr::value(false))).as("condition_matched") })
        .from("samples")

        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::table_column("samples", "conditions") }), "condition", {}, { .lateral_ = true, .columns_ = sourceColumns12 })
        .join(ruvia::pg_join_type::left, numbers, "condition_number", ruvia::db_expr::value(true), { .lateral_ = true })
        .join(ruvia::pg_join_type::left, current, "current_value", ruvia::db_expr::value(true), { .lateral_ = true })
        .join(ruvia::pg_join_type::left, previous, "previous_value", ruvia::db_expr::value(true), { .lateral_ = true });
    Query evaluated;
    for (const auto name : { std::string_view{ "input_sequence" }, Rule::column<"id">().name() }) {
        evaluated.add_select(ruvia::db_expr::column(name)).add_group_by(ruvia::db_expr::column(name));
    }
    evaluated.add_select((ruvia::db_expr::case_when({ { ruvia::db_expr::column(Rule::column<"logic">().name()) == "and", ruvia::pg_expr::bool_and(ruvia::db_expr::column("condition_matched")) } }, ruvia::pg_expr::bool_or(ruvia::db_expr::column("condition_matched")))).as("matched"))
        .from("conditions")
        .add_group_by(ruvia::db_expr::column(Rule::column<"logic">().name()));
    query.with("conditions", conditions).with("evaluated", evaluated).select({ ruvia::db_expr::column("input_sequence"), (ruvia::db_expr::column(Rule::column<"id">().name())).cast(Type::text).as("id"), ruvia::db_expr::column(Rule::column<"name">().name()), ruvia::db_expr::column(Rule::column<"severity">().name()), (ruvia::db_expr::column(Rule::column<"device_id">().name())).cast(Type::text).as("device_id"), ruvia::db_expr::coalesce({ ruvia::db_expr::column("device_code"), ruvia::db_expr::value("") }).as("device_code"), ruvia::db_expr::column("matched"), ruvia::db_expr::column(Rule::column<"silence_duration">().name()), ruvia::db_expr::column(Rule::column<"recovery_condition">().name()), ruvia::db_expr::column(Rule::column<"recovery_wait_seconds">().name()), (ruvia::db_expr::coalesce({ ruvia::db_expr::column("data"), (ruvia::db_expr::value("{}")).cast(Type::jsonb) })).cast(Type::text).as("data") }).from("evaluated").join_using(ruvia::db_join_type::inner, "samples", { "input_sequence", Rule::column<"id">().name() }).add_order_by(ruvia::db_expr::column("input_sequence")).add_order_by(ruvia::db_expr::column(Rule::column<"id">().name()));
}

ruvia::db_expr AlertEvaluator::sampleValue(std::string_view column) {
    return ruvia::pg_expr::json_get_text(ruvia::pg_expr::binary(ruvia::pg_expr::json_get(ruvia::db_expr::table_column("samples", column), "values"), ruvia::pg_binary_operator::json_get, conditionText("elementKey")), "value");
}

ruvia::db_expr AlertEvaluator::conditionText(std::string_view key) {
    return ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("condition", "value"), key);
}

ruvia::db_query_builder<entities::AlertRuleEntity> AlertEvaluator::telemetryEvaluationQuery(
    ruvia::db_transaction& transaction,
    const std::vector<const service::message::ParsedDeviceMessage*>& messages
) {
    using Receipt = persistence::AlertEvaluationReceiptEntity;
    using State = persistence::AlertInputStateEntity;
    using Rule = entities::AlertRuleEntity;
    using Device = service::device::entities::DeviceEntity;
    const auto input = sampleRows(messages.size(), [&](std::size_t index) {
        return InputAdvance{ messages[index] };
    });
    // One input per device in a wave. Claim each message once, before expanding
    // its rules; only the transaction that inserted the receipt may apply them.
    ruvia::db_query active;
    active.select(Rule::column<"id">("rule").to_expr())
        .from(Rule::table_name(), "rule")
        .join(ruvia::db_join_type::inner, Device::table_name(), Device::column<"id">("device") == Rule::column<"device_id">("rule"))
        .and_where(Rule::column<"device_id">("rule") == Receipt::column<"device_id">("input"));
    activeRules(active);
    ruvia::db_query candidates;
    candidates.select({ Receipt::column<"message_id">("input").to_expr(), Receipt::column<"device_id">("input").to_expr() })
        .from("input")
        .and_where(ruvia::db_predicate::exists(active))
        .add_order_by(Receipt::column<"message_id">("input").to_expr());
    auto receipted = transaction.repository<Receipt>().insert_builder();
    const std::array<ruvia::borrowed_text, 1> target{ Receipt::column<"message_id">().name() };
    receipted.insert_from({ Receipt::column<"message_id">().name(), Receipt::column<"device_id">().name() }, candidates)
        .on_conflict({ .conflict_target_ = target, .do_nothing_ = true })
        .returning({ Receipt::column<"message_id">().select(), Receipt::column<"device_id">().select() });

    ruvia::db_query samples;
    // 输入行已由本事务的 upsert 锁定。仅当前消息（含重放）可读它的前值；迟到消息没有可用前值。
    samples.select({ ruvia::db_expr::table_column("input", "input_sequence"), ruvia::db_expr::star("rule"), ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("device").to_expr(), "device_code").as("device_code"), ruvia::db_expr::table_column("input", "data"), State::column<"previous_data">("state").to_expr(), ruvia::db_expr::call("to_timestamp", { ruvia::db_expr::table_column("input", "observed_at_ms").cast(Type::double_) / 1000.0 }).as("observed_at") })
        .from("input")
        .join_using(ruvia::db_join_type::inner, "receipted", { "message_id", "device_id" })
        .join_using(ruvia::db_join_type::left, State::table_name(), "state", { "message_id", "device_id" })
        .join_using(ruvia::db_join_type::inner, Rule::table_name(), "rule", { Rule::column_name<"device_id">() })
        .join(ruvia::db_join_type::inner, Device::table_name(), Device::column<"id">("device") == Rule::column<"device_id">("rule"));
    activeRules(samples);
    ruvia::db_query evaluation;
    evaluation.with("samples", samples);
    appendEvaluation(evaluation);
    auto builder = transaction.repository<Rule>().query_builder("evaluation");
    builder.with("input", input)
        .with("receipted", receipted)
        .with("evaluation", evaluation)
        .from_cte("evaluation")
        .select({ ruvia::db_selection::star("evaluation") });
    return builder;
}

ruvia::db_query AlertEvaluator::offlineEvaluationQuery(const std::set<std::string, std::less<>>& ruleIds) {
    ruvia::model_array<ruvia::uuid> ids;
    ids.reserve(ruleIds.size());
    for (const auto& id : ruleIds) {
        ids.emplace_back(id);
    }
    const ruvia::pg_source_column idColumn[]{ { "value" } };
    ruvia::pg_query requested;
    requested.select(ruvia::db_expr::column("value").cast(Type::uuid).as("rule_id"))
        .from_function(ruvia::db_expr::call("jsonb_array_elements_text", { ruvia::db_expr::value(ruvia::to_json(ids)).cast(Type::jsonb) }), "ids", { .columns_ = idColumn });
    ruvia::db_query rules;
    rules.select({ ((ruvia::db_expr::value(0)).cast(Type::big_int)).as("input_sequence"), ruvia::db_expr::star("rule"), service::device::entities::DeviceEntity::column<"name">("device").as("device_name"), (ruvia::pg_expr::json_get_text(service::device::entities::DeviceEntity::column<"protocol_params">("device").to_expr(), "device_code")).as("device_code") })
        .from("requested")
        .join(ruvia::db_join_type::inner, service::alert::entities::AlertRuleEntity::table_name(), "rule", service::alert::entities::AlertRuleEntity::column<"id">("rule").to_expr() == ruvia::db_expr::table_column("requested", "rule_id"))
        .join(ruvia::db_join_type::inner, service::device::entities::DeviceEntity::table_name(), service::device::entities::DeviceEntity::column<"id">("device") == service::alert::entities::AlertRuleEntity::column<"device_id">("rule"));
    activeRules(rules);
    ruvia::db_query samples;
    samples.select({ ruvia::db_expr::star("rules"), service::alert::persistence::AlertInputStateEntity::column<"data">("state").to_expr(), (ruvia::db_expr::call("to_timestamp", { (service::alert::persistence::AlertInputStateEntity::column<"observed_at_ms">("state").to_expr()).cast(Type::double_) / 1000.0 })).as("observed_at"), service::alert::persistence::AlertInputStateEntity::column<"previous_data">("state").to_expr() })
        .from("rules")
        .join_using(ruvia::db_join_type::left, persistence::AlertInputStateEntity::table_name(), "state", { persistence::AlertInputStateEntity::column_name<"device_id">() });
    ruvia::db_query query;

    query.with("requested", requested).with("rules", rules).with("samples", samples);
    appendEvaluation(query);
    return query;
}

ruvia::task<void> AlertEvaluator::drainOutbox(ruvia::web_worker_context& context) {
    using Outbox = service::alert::persistence::AlertEventOutboxEntity;
    // Concurrent drains share the event's durable ID; the publication script
    // admits it only once. Delete only after successful publication.
    auto database = ruvia::db(context);
    while (true) {
        auto eventsQueryBuilder = database.template repository<Outbox>().query_builder();
        eventsQueryBuilder
            .select({
                { "event_id", (ruvia::db_expr::column(Outbox::column<"event_id">().name())).cast(Type::text) },
                Outbox::column<"event_type">().select(),
                { "device_id", (ruvia::db_expr::column(Outbox::column<"device_id">().name())).cast(Type::text) },
                Outbox::column<"device_code">().select(),
                Outbox::column<"occurred_at_ms">().select(),
                { "data", (ruvia::db_expr::column(Outbox::column<"data">().name())).cast(Type::text) },
            })
            .order_by(ruvia::db_expr::column(Outbox::column<"created_at">().name()))
            .add_order_by(ruvia::db_expr::column(Outbox::column<"event_id">().name()))
            .limit(256);
        const auto events = co_await eventsQueryBuilder.get_many();
        if (events.empty()) {
            co_return;
        }
        co_await service::live::notifyOutboxIfWorker(context);
        co_await publishOutboxRows(context, database, events);
    }
}

template <typename Database>
ruvia::task<void> AlertEvaluator::applyBatch(Database& database, std::span<const Evaluation> evaluations) {
    const ruvia::pg_source_column incomingColumns[]{
        { "rule_id", { Type::uuid } },
        { "matched", { Type::boolean } },
        { "record_id", { Type::uuid } },
        { "device_id", { Type::uuid } },
        { "severity", { Type::text } },
        { "message", { Type::text } },
        { "detail", { Type::jsonb } },
        { "silence_duration", { Type::integer } },
        { "recovery_condition", { Type::text } },
        { "recovery_wait_seconds", { Type::integer } },
        { "rule_name", { Type::text } },
        { "device_code", { Type::text } },
        { "occurred_at_ms", { Type::big_int } }
    };
    ruvia::model_array<RuleInputRow> rows;
    rows.resize(evaluations.size());
    for (std::size_t index = 0; index < evaluations.size(); ++index) {
        const auto& evaluation = evaluations[index];
        rows[index].set<"rule_id">(ruvia::uuid{ evaluation.ruleId }).set<"matched">(evaluation.matched).set<"record_id">(ruvia::uuid{ evaluation.recordId }).set<"device_id">(ruvia::uuid{ evaluation.deviceId }).set<"severity">(evaluation.severity).set<"message">(evaluation.message).set<"detail">(ruvia::json_object::parse(evaluation.data).value()).set<"silence_duration">(evaluation.silence).set<"recovery_condition">(evaluation.recovery).set<"recovery_wait_seconds">(evaluation.recoveryWait).set<"rule_name">(evaluation.ruleName).set<"device_code">(evaluation.deviceCode).set<"occurred_at_ms">(evaluation.occurredAtMs);
    }
    const auto incoming = recordset(rows, incomingColumns);
    ruvia::db_query stateRows;
    const auto initialRecovery = ruvia::db_expr::case_when(
        { { ruvia::db_expr::table_column("incoming", "matched"), ruvia::db_expr::null() } },
        ruvia::db_expr::now()
    );
    stateRows
        .select({ ruvia::db_expr::table_column("incoming", "rule_id"), ruvia::db_expr::table_column("incoming", "matched"), initialRecovery, ruvia::db_expr::now(), ruvia::db_expr::now() })
        .from("incoming", "incoming");

    using RuleState = persistence::AlertRuleStateEntity;
    auto statesBuilder = database.template repository<RuleState>().insert_builder();
    const std::array<std::string_view, 5> statesColumns{ RuleState::column<"rule_id">().name(), RuleState::column<"matched">().name(), RuleState::column<"recovery_started_at">().name(), RuleState::column<"last_evaluated_at">().name(), RuleState::column<"updated_at">().name() };
    const auto recoveryStarted = ruvia::db_expr::case_when(
        { { service::alert::persistence::AlertRuleStateEntity::column<"matched">().excluded(), ruvia::db_expr::null() },
          { service::alert::persistence::AlertRuleStateEntity::column<"matched">("alert_rule_state").to_expr(), ruvia::db_expr::now() } },
        ruvia::db_expr::coalesce({ service::alert::persistence::AlertRuleStateEntity::column<"recovery_started_at">("alert_rule_state").to_expr(), ruvia::db_expr::now() })
    );
    const std::array<ruvia::borrowed_text, 1> sourceColumns5{ { RuleState::column<"rule_id">().name() } };
    const std::array<ruvia::db_assignment, 4> conflictUpdates6{ { RuleState::column<"recovery_started_at">().set(recoveryStarted), RuleState::column<"matched">().set_excluded(), RuleState::column<"last_evaluated_at">().set_now(), RuleState::column<"updated_at">().set_now() } };

    statesBuilder.insert_from(statesColumns, stateRows).on_conflict({ .conflict_target_ = sourceColumns5, .update_set_ = conflictUpdates6 }).returning({ service::alert::persistence::AlertRuleStateEntity::column<"rule_id">().select(), service::alert::persistence::AlertRuleStateEntity::column<"recovery_started_at">().select() });

    ruvia::db_query activeRecord;
    activeRecord
        .select((ruvia::db_expr::value(std::int64_t{ 1 })).cast(Type::integer))
        .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
        .and_where(service::alert::entities::OpenAlertRecordEntity::column<"rule_id">("record").to_expr() == ruvia::db_expr::table_column("incoming", "rule_id"))
        .and_where(service::alert::entities::OpenAlertRecordEntity::column<"status">("record").in({ "active", "acknowledged" }));
    ruvia::db_query recentRecord;
    const auto silenceWindow = ruvia::db_expr::table_column("incoming", "silence_duration") * ruvia::pg_expr::interval("1 second");
    recentRecord
        .select((ruvia::db_expr::value(std::int64_t{ 1 })).cast(Type::integer))
        .from(service::alert::entities::OpenAlertRecordEntity::table_name(), "record")
        .and_where(service::alert::entities::OpenAlertRecordEntity::column<"rule_id">("record").to_expr() == ruvia::db_expr::table_column("incoming", "rule_id"))
        .and_where(service::alert::entities::OpenAlertRecordEntity::column<"triggered_at">("record").to_expr() > (ruvia::db_expr::now() - silenceWindow));

    ruvia::db_query createdRows;
    createdRows
        .select({ ruvia::db_expr::table_column("incoming", "record_id"), ruvia::db_expr::table_column("incoming", "rule_id"), ruvia::db_expr::table_column("incoming", "device_id"), ruvia::db_expr::table_column("incoming", "severity"), (ruvia::db_expr::value("active")).cast(Type::text), ruvia::db_expr::table_column("incoming", "message"), ruvia::db_expr::table_column("incoming", "detail"), ruvia::db_expr::now() })
        .from("incoming", "incoming")
        .and_where(ruvia::db_expr::table_column("incoming", "matched"))
        .and_where(ruvia::db_predicate::not_exists(activeRecord))
        .and_where(ruvia::db_predicate::not_exists(recentRecord));
    using Record = service::alert::entities::OpenAlertRecordEntity;
    auto createdBuilder = database.template repository<Record>().insert_builder();
    const std::array<std::string_view, 8> createdColumns{ Record::column<"id">().name(), Record::column<"rule_id">().name(), Record::column<"device_id">().name(), Record::column<"severity">().name(), Record::column<"status">().name(), Record::column<"message">().name(), Record::column<"detail">().name(), Record::column<"triggered_at">().name() };
    createdBuilder.insert_from(createdColumns, createdRows).on_conflict({ .do_nothing_ = true }).returning({ service::alert::entities::OpenAlertRecordEntity::column<"id">().select(), service::alert::entities::OpenAlertRecordEntity::column<"rule_id">().select() });

    auto resolvedBuilder = database.template repository<service::alert::entities::OpenAlertRecordEntity>().update_builder("record");
    const auto reverseReady = (ruvia::db_expr::table_column("incoming", "recovery_condition") == "reverse") && (ruvia::db_expr::table_column("states", "recovery_started_at").is_not_null() && (ruvia::db_expr::table_column("states", "recovery_started_at") <= (ruvia::db_expr::now() - (ruvia::db_expr::table_column("incoming", "recovery_wait_seconds") * ruvia::pg_expr::interval("1 second")))));
    const auto autoSuffix = ruvia::db_expr::call(
        "substring",
        { ruvia::db_expr::table_column("incoming", "recovery_condition"),
          (ruvia::db_expr::value(6)).cast(Type::integer) }
    );
    const auto autoSeconds = (ruvia::db_expr::null_if(autoSuffix, (ruvia::db_expr::value("")).cast(Type::text))).cast(Type::integer);
    const auto autoWait = ruvia::db_expr::coalesce({ autoSeconds, (ruvia::db_expr::value(0)).cast(Type::integer) });
    const auto autoWindow = ruvia::db_expr::greatest({ (ruvia::db_expr::value(0)).cast(Type::integer), autoWait }) * ruvia::pg_expr::interval("1 second");
    const auto autoReady = ruvia::db_expr::table_column("incoming", "recovery_condition").like("auto_%") && (service::alert::entities::OpenAlertRecordEntity::column<"triggered_at">("record").to_expr() <= (ruvia::db_expr::now() - autoWindow));
    ruvia::pg_write_query_builder(resolvedBuilder.set(service::alert::entities::OpenAlertRecordEntity::column<"status">().set((ruvia::db_expr::value("resolved")).cast(Type::text))).set(service::alert::entities::OpenAlertRecordEntity::column<"resolved_at">().set_now()).set(service::alert::entities::OpenAlertRecordEntity::column<"updated_at">().set_now())).update_from_cte("incoming", "incoming").builder().join_cte(ruvia::db_join_type::inner, "states", "states", ruvia::db_expr::table_column("states", "rule_id") == ruvia::db_expr::table_column("incoming", "rule_id")).and_where(ruvia::db_expr::table_column("incoming", "matched").is_false()).and_where(service::alert::entities::OpenAlertRecordEntity::column<"rule_id">("record").to_expr() == ruvia::db_expr::table_column("incoming", "rule_id")).and_where(service::alert::entities::OpenAlertRecordEntity::column<"status">("record").in({ "active", "acknowledged" })).and_where(reverseReady || autoReady).returning({ service::alert::entities::OpenAlertRecordEntity::column<"id">("record").select(), { "rule_id", ruvia::db_expr::table_column("incoming", "rule_id") } });

    ruvia::db_query changes;
    changes
        .select({ ((ruvia::db_expr::value("device.alert.triggered")).cast(Type::text)).as("event_type"), ((ruvia::db_expr::value("active")).cast(Type::text)).as("status"), (ruvia::db_expr::table_column("created", "id")).as("id"), (ruvia::db_expr::table_column("created", "rule_id")).as("rule_id") })
        .from("created", "created");
    ruvia::db_query resolvedChanges;
    resolvedChanges
        .select({ (ruvia::db_expr::value("device.alert.resolved")).cast(Type::text), (ruvia::db_expr::value("resolved")).cast(Type::text), ruvia::db_expr::table_column("resolved", "id"), ruvia::db_expr::table_column("resolved", "rule_id") })
        .from("resolved", "resolved");
    changes.combine(ruvia::db_set_operation::union_all, resolvedChanges);

    ruvia::db_query queuedRows;
    const auto jsonKey = [](std::string_view key) {
        return (ruvia::db_expr::value(key)).cast(Type::text);
    };
    const auto alertObject = ruvia::pg_expr::jsonb_build_object({ jsonKey("id"), ruvia::db_expr::table_column("changes", "id"), jsonKey("ruleId"), ruvia::db_expr::table_column("incoming", "rule_id"), jsonKey("ruleName"), ruvia::db_expr::table_column("incoming", "rule_name"), jsonKey("severity"), ruvia::db_expr::table_column("incoming", "severity"), jsonKey("status"), ruvia::db_expr::table_column("changes", "status") });
    const auto eventData = ruvia::pg_expr::jsonb_build_object({ jsonKey("alert"), alertObject, jsonKey("values"), ruvia::db_expr::table_column("incoming", "detail") });
    queuedRows
        .select({ ruvia::db_expr::table_column("changes", "id"), ruvia::db_expr::table_column("changes", "event_type"), ruvia::db_expr::table_column("changes", "rule_id"), ruvia::db_expr::table_column("incoming", "device_id"), ruvia::db_expr::table_column("incoming", "device_code"), ruvia::db_expr::table_column("incoming", "occurred_at_ms"), eventData })
        .from("changes", "changes")
        .join_using(ruvia::db_join_type::inner, "incoming", { "rule_id" });
    using Outbox = persistence::AlertEventOutboxEntity;
    auto queuedBuilder = database.template repository<Outbox>().insert_builder();
    const std::array<std::string_view, 7> queuedColumns{ Outbox::column<"event_id">().name(), Outbox::column<"event_type">().name(), Outbox::column<"rule_id">().name(), Outbox::column<"device_id">().name(), Outbox::column<"device_code">().name(), Outbox::column<"occurred_at_ms">().name(), Outbox::column<"data">().name() };
    const std::array<ruvia::borrowed_text, 2> sourceColumns7{ { Outbox::column<"event_id">().name(), Outbox::column<"event_type">().name() } };
    queuedBuilder.with("incoming", incoming)
        .with("states", statesBuilder)
        .with("created", createdBuilder)
        .with("resolved", resolvedBuilder)
        .with("changes", changes)
        .insert_from(queuedColumns, queuedRows)
        .on_conflict({ .conflict_target_ = sourceColumns7, .do_nothing_ = true });
    (void)co_await queuedBuilder.execute();
}

AlertEvaluator::Evaluation AlertEvaluator::evaluation(
    persistence::RuleEvaluation&& row,
    std::string recordId,
    std::int64_t occurredAtMs
) {
    auto message = row.get<"name">() + " 触发告警";
    return Evaluation{
        .ruleId = std::move(row).take<"id">(),
        .ruleName = std::move(row).take<"name">(),
        .severity = std::move(row).take<"severity">(),
        .deviceId = std::move(row).take<"device_id">(),
        .deviceCode = std::move(row).take<"device_code">(),
        .matched = row.has_value<"matched">() && row.get<"matched">(),
        .silence = row.get<"silence_duration">(),
        .recovery = std::move(row).take<"recovery_condition">(),
        .recoveryWait = row.get<"recovery_wait_seconds">(),
        .data = std::move(row).take<"data">(),
        .recordId = std::move(recordId),
        .message = std::move(message),
        .occurredAtMs = occurredAtMs,
    };
}

template <typename Database>
ruvia::task<void> AlertEvaluator::applyEvaluations(Database& database, std::span<const Evaluation> evaluations) {
    constexpr std::size_t kBatchSize = 256;
    while (!evaluations.empty()) {
        const auto count = std::min(kBatchSize, evaluations.size());
        co_await applyBatch(database, evaluations.first(count));
        evaluations = evaluations.subspan(count);
    }
}

ruvia::task<void>
AlertEvaluator::evaluateOfflineDue(ruvia::web_worker_context& context) {
    const auto now = service::message::utcNowMilliseconds();
    const auto due = co_await metadata::dueOffline(ruvia::redis(context), now);
    if (due.empty()) {
        co_return;
    }
    std::set<std::string, std::less<>> uniqueRules;
    for (const auto& member : due) {
        const auto separator = member.find(':');
        const auto ruleId = member.substr(0, separator);
        if (separator != std::string::npos && ruvia::uuid::try_parse(ruleId)) {
            uniqueRules.emplace(ruleId);
        }
    }
    if (!uniqueRules.empty()) {
        const auto evaluationPlan = offlineEvaluationQuery(uniqueRules);
        auto evaluationBuilder = ruvia::db(context).template repository<service::alert::entities::AlertRuleEntity>().query_builder("evaluation");
        evaluationBuilder.with("evaluation", evaluationPlan).from_cte("evaluation").select({ ruvia::db_selection::star("evaluation") });
        auto rules = co_await evaluationBuilder.get_many<persistence::RuleEvaluation>();
        std::vector<Evaluation> evaluations;
        evaluations.reserve(rules.size());
        for (auto& row : rules) {
            evaluations.push_back(evaluation(std::move(row), service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>()), now));
        }
        auto database = ruvia::db(context);
        co_await applyEvaluations(database, evaluations);
        co_await drainOutbox(context);
    }
    co_await metadata::removeOfflineDeadlines(ruvia::redis(context), due);
}

ruvia::task<void> AlertEvaluator::evaluateSamples(
    ruvia::web_worker_context& context,
    ruvia::db_transaction& transaction,
    const std::vector<const service::message::ParsedDeviceMessage*>& messages
) {
    auto evaluationBuilder = telemetryEvaluationQuery(transaction, messages);
    auto rules = co_await evaluationBuilder.get_many<persistence::RuleEvaluation>();
    std::vector<Evaluation> allEvaluations;
    allEvaluations.reserve(rules.size());
    for (auto& row : rules) {
        const auto sequence = static_cast<std::size_t>(row.get<"input_sequence">());
        allEvaluations.push_back(
            evaluation(
                std::move(row),
                service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>()),
                messages.at(sequence)->observedAtMs
            )
        );
    }
    co_await applyEvaluations(transaction, allEvaluations);
}

namespace {

// 按到达顺序只保留最后两次严格推进。迟到的样本即便排在二者之间，也不能成为前值。
InputAdvance foldInputs(std::span<const Sample* const> samples) {
    InputAdvance result{ samples.front() };
    for (const auto* sample : samples.subspan(1)) {
        if (sample->observedAtMs > result.latest->observedAtMs ||
            (sample->observedAtMs == result.latest->observedAtMs && ruvia::uuid(sample->messageId) > ruvia::uuid(result.latest->messageId))) {
            result.previous = std::exchange(result.latest, sample);
        }
    }
    return result;
}

template <typename Database>
auto inputUpsert(Database& database, std::span<const InputAdvance> inputs) {
    using State = persistence::AlertInputStateEntity;
    using Type = ruvia::db_data_type;
    using Expr = ruvia::db_expr;
    const std::array<std::string_view, 5> columns{ State::column<"device_id">().name(), State::column<"observed_at_ms">().name(), State::column<"message_id">().name(), State::column<"data">().name(), State::column<"previous_data">().name() };
    const auto incoming = sampleRows(inputs.size(), [&](std::size_t index) {
        return inputs[index];
    });
    ruvia::db_query rows;
    rows.select({ Expr::column("device_id"), Expr::column("observed_at_ms"), Expr::column("message_id"), Expr::column("data"), Expr::coalesce({ Expr::column("previous_data"), Expr::value("{}").cast(Type::jsonb) }) })
        .from("incoming")
        .add_order_by(Expr::column("device_id"));
    auto builder = database.template repository<State>().insert_builder();
    builder.with("incoming", incoming);
    const auto storedKey = ruvia::db_tuple({ State::column<"observed_at_ms">(State::table_name()).to_expr(), State::column<"message_id">(State::table_name()).to_expr() });
    auto priorData = State::column<"data">(State::table_name()).to_expr();
    if (std::ranges::any_of(inputs, &InputAdvance::previous)) {
        // 冲突时在行锁下比较：若批内前值没有越过库中游标，实际前值仍是库中当前值。
        ruvia::db_query advanced;
        advanced.select(State::column<"device_id">("incoming").to_expr())
            .from("incoming")
            .and_where(State::column<"device_id">("incoming") == State::column<"device_id">(State::table_name()))
            .and_where(ruvia::db_tuple({ Expr::table_column("incoming", "previous_at_ms"), Expr::table_column("incoming", "previous_id") }) > storedKey);
        priorData = Expr::case_when({ { ruvia::db_predicate::exists(advanced), State::column<"previous_data">().excluded() } }, priorData);
    }
    const auto newer = ruvia::db_tuple({ State::column<"observed_at_ms">().excluded(), State::column<"message_id">().excluded() }) > storedKey;
    const std::array<ruvia::borrowed_text, 1> target{ State::column<"device_id">().name() };
    const std::array<ruvia::db_assignment, 4> updates{
        State::column<"previous_data">().set(priorData),
        State::column<"data">().set_excluded(),
        State::column<"observed_at_ms">().set_excluded(),
        State::column<"message_id">().set_excluded()
    };
    builder.insert_from(columns, rows).on_conflict({ .conflict_target_ = target, .update_set_ = updates, .update_where_ = newer });
    return builder;
}

} // namespace

ruvia::task<void> AlertEvaluator::evaluateTelemetry(ruvia::web_worker_context& context, const std::vector<service::message::StreamMessage>& entries) {
    if (entries.empty()) {
        co_return;
    }
    std::vector<service::message::ParsedDeviceMessage> messages;
    messages.reserve(entries.size());
    for (const auto& entry : entries) {
        auto& sample = messages.emplace_back(service::message::parsedFrom(entry));
        // Redis 投影键和 PG 行锁使用同一规范 UUID，避免混合大小写导致同一波重复写入。
        if (sample.deviceId.find_first_of("ABCDEF") != std::string::npos) {
            sample.deviceId = ruvia::uuid{ sample.deviceId }.to_string();
        }
    }
    co_await service::configuration::fenceAcquisition(context, messages);
    std::erase_if(messages, [](const auto& value) {
        return value.historyOnly;
    });
    auto metadataState = co_await metadata::activity(context, messages);
    if (metadataState.offlineRules) {
        co_await metadata::schedule(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, messages);
    }
    std::vector<const metadata::Activity::Device*> pending;
    pending.reserve(metadataState.devices.size());
    for (auto& [id, device] : metadataState.devices) {
        std::erase_if(device.samples, [](const auto* sample) {
            return service::telemetry::contract::isSl651EmptyReport(*sample);
        });
        if (!device.samples.empty()) {
            pending.push_back(&device);
        }
    }

    auto database = ruvia::db(context);
    std::vector<InputAdvance> inputs;
    inputs.reserve(pending.size());
    std::vector<const Sample*> active;
    for (std::size_t wave = 0; !pending.empty(); ++wave) {
        inputs.clear();
        active.clear();
        std::size_t remaining = 0;
        for (const auto* device : pending) {
            if (!device->active) {
                inputs.push_back(foldInputs(device->samples));
                continue;
            }
            const auto* sample = device->samples[wave];
            inputs.push_back({ sample });
            active.push_back(sample);
            if (wave + 1 < device->samples.size()) {
                pending[remaining++] = device;
            }
        }
        pending.resize(remaining);
        if (active.empty()) {
            auto upsert = inputUpsert(database, inputs);
            (void)co_await upsert.execute();
            co_return;
        }
        // 混合批次的无规则输入随首波提交。规则的 256 行分块不是事务边界。
        co_await database.in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            auto upsert = inputUpsert(transaction, inputs);
            (void)co_await upsert.execute();
            co_await evaluateSamples(context, transaction, active);
        });
        // Also drain on replay after a commit whose Redis publication failed.
        co_await drainOutbox(context);
    }
}

common::AlertControlPort controlPort() {
    return common::AlertControlPort{
        .refresh = &metadata::refresh<ruvia::context>,
    };
}

} // namespace service::alert
