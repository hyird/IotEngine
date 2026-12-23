#include "service/features/alert/alert.processor.h"

#include <algorithm>
#include <memory>
#include <span>
#include <tuple>
#include <unordered_map>

#include <ruvia/db_installer.h>
#include <ruvia/stop_token.h>

#include "service/common/messaging/envelope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/types/uuid.h"
#include "service/features/configuration/configuration.processor.h"
#include "service/features/live/live.processor.h"
#include "service/features/telemetry/telemetry.protocol.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/device/device.tables.entity.h"

namespace service::alert {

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
    conditions.select({ ruvia::db_expr::star("samples"), (ruvia::db_expr::table_column("condition", "value")).as("condition"), (ruvia::db_expr::case_when({ { ruvia::pg_expr::json_text_equals(condition, "type", "offline"), offline }, { ruvia::pg_expr::json_text_equals(condition, "type", "threshold"), ruvia::db_expr::case_when(thresholdCases, ruvia::db_expr::value(false)) }, { ruvia::pg_expr::json_text_equals(condition, "type", "rate_of_change"), rateMatched } }, ruvia::db_expr::value(false))).as("condition_matched") })
        .from("samples")

        .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::table_column("samples", "conditions") }), "condition", {}, { .lateral_ = true, .columns_ = sourceColumns12 })
        .join(ruvia::pg_join_type::left, numbers, "condition_number", ruvia::db_expr::value(true), { .lateral_ = true })
        .join(ruvia::pg_join_type::left, current, "current_value", ruvia::db_expr::value(true), { .lateral_ = true })
        .join(ruvia::pg_join_type::left, previous, "previous_value", ruvia::db_expr::value(true), { .lateral_ = true });
    Query evaluated;
    for (const auto name : { std::string_view{ "input_sequence" }, Rule::column<"id">().name(), Rule::column<"name">().name(), Rule::column<"severity">().name(), Rule::column<"device_id">().name(), std::string_view{ "device_code" }, Rule::column<"silence_duration">().name(), Rule::column<"recovery_condition">().name(), Rule::column<"recovery_wait_seconds">().name(), std::string_view{ "data" } }) {
        evaluated.add_select(ruvia::db_expr::column(name)).add_group_by(ruvia::db_expr::column(name));
    }
    evaluated.add_select((ruvia::db_expr::case_when({ { ruvia::db_expr::column(Rule::column<"logic">().name()) == "and", ruvia::pg_expr::bool_and(ruvia::db_expr::column("condition_matched")) } }, ruvia::pg_expr::bool_or(ruvia::db_expr::column("condition_matched")))).as("matched"))
        .from("conditions")
        .add_group_by(ruvia::db_expr::column(Rule::column<"logic">().name()));
    query.with("conditions", conditions).with("evaluated", evaluated).select({ ruvia::db_expr::column("input_sequence"), (ruvia::db_expr::column(Rule::column<"id">().name())).cast(Type::text).as("id"), ruvia::db_expr::column(Rule::column<"name">().name()), ruvia::db_expr::column(Rule::column<"severity">().name()), (ruvia::db_expr::column(Rule::column<"device_id">().name())).cast(Type::text).as("device_id"), ruvia::db_expr::coalesce({ ruvia::db_expr::column("device_code"), ruvia::db_expr::value("") }).as("device_code"), ruvia::db_expr::column("matched"), ruvia::db_expr::column(Rule::column<"silence_duration">().name()), ruvia::db_expr::column(Rule::column<"recovery_condition">().name()), ruvia::db_expr::column(Rule::column<"recovery_wait_seconds">().name()), (ruvia::db_expr::coalesce({ ruvia::db_expr::column("data"), (ruvia::db_expr::value("{}")).cast(Type::jsonb) })).cast(Type::text).as("data") }).from("evaluated").add_order_by(ruvia::db_expr::column("input_sequence")).add_order_by(ruvia::db_expr::column(Rule::column<"id">().name()));
}

ruvia::db_expr AlertEvaluator::sampleValue(std::string_view column) {
    return ruvia::pg_expr::json_get_text(ruvia::pg_expr::binary(ruvia::pg_expr::json_get(ruvia::db_expr::table_column("samples", column), "values"), ruvia::pg_binary_operator::json_get, conditionText("elementKey")), "value");
}

ruvia::db_expr AlertEvaluator::conditionText(std::string_view key) {
    return ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("condition", "value"), key);
}

ruvia::db_query_builder<entities::AlertRuleEntity> AlertEvaluator::telemetryEvaluationQuery(
    ruvia::db_transaction& transaction,
    const std::vector<const service::message::ParsedDeviceMessage*>& messages,
    const std::vector<std::string_view>& previousData
) {
    using Receipt = persistence::AlertEvaluationReceiptEntity;
    using Rule = entities::AlertRuleEntity;
    using Device = service::device::entities::DeviceEntity;
    ruvia::db_query input;
    for (std::size_t i = 0; i < messages.size(); ++i) {
        input.values({ (ruvia::db_expr::value(static_cast<std::int64_t>(i))).cast(Type::big_int), (ruvia::db_expr::value(messages[i]->messageId)).cast(Type::uuid), (ruvia::db_expr::value(messages[i]->deviceId)).cast(Type::uuid), (ruvia::db_expr::value(messages[i]->valuesJson)).cast(Type::jsonb), (ruvia::db_expr::value(previousData[i])).cast(Type::jsonb), (ruvia::db_expr::value(messages[i]->observedAtMs)).cast(Type::big_int) });
    }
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
    samples.select({ ruvia::db_expr::table_column("input", "input_sequence"), ruvia::db_expr::star("rule"), ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("device").to_expr(), "device_code").as("device_code"), ruvia::db_expr::table_column("input", "data"), ruvia::db_expr::table_column("input", "previous_data"), ruvia::db_expr::call("to_timestamp", { ruvia::db_expr::table_column("input", "observed_at_ms").cast(Type::double_) / 1000.0 }).as("observed_at") })
        .from("input")
        .join_using(ruvia::db_join_type::inner, "receipted", { "message_id", "device_id" })
        .join_using(ruvia::db_join_type::inner, Rule::table_name(), "rule", { Rule::column_name<"device_id">() })
        .join(ruvia::db_join_type::inner, Device::table_name(), Device::column<"id">("device") == Rule::column<"device_id">("rule"));
    activeRules(samples);
    ruvia::db_query evaluation;
    evaluation.with("samples", samples);
    appendEvaluation(evaluation);
    const std::array<ruvia::borrowed_text, 6> columns{ "input_sequence", "message_id", "device_id", "data", "previous_data", "observed_at_ms" };
    auto builder = transaction.repository<Rule>().query_builder("evaluation");
    builder.with("input", input, { .columns_ = columns })
        .with("receipted", receipted)
        .with("evaluation", evaluation)
        .from_cte("evaluation")
        .select({ ruvia::db_selection::star("evaluation") });
    return builder;
}

ruvia::db_query AlertEvaluator::offlineEvaluationQuery(const std::set<std::string, std::less<>>& ruleIds) {
    ruvia::db_query requested;
    for (const auto& id : ruleIds) {
        requested.values({ (ruvia::db_expr::value(id)).cast(Type::uuid) });
    }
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

    const std::array<ruvia::borrowed_text, 1> sourceColumns10{ { service::alert::persistence::AlertRuleStateEntity::column<"rule_id">().name() } };
    query.with("requested", requested, { .columns_ = sourceColumns10 }).with("rules", rules).with("samples", samples);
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
    ruvia::db_query incoming;
    for (const auto& evaluation : evaluations) {
        incoming.values({ (ruvia::db_expr::value(std::string_view(evaluation.ruleId))).cast(Type::uuid), (ruvia::db_expr::value(evaluation.matched)).cast(Type::boolean), (ruvia::db_expr::value(std::string_view(evaluation.recordId))).cast(Type::uuid), (ruvia::db_expr::value(std::string_view(evaluation.deviceId))).cast(Type::uuid), (ruvia::db_expr::value(std::string_view(evaluation.severity))).cast(Type::text), (ruvia::db_expr::value(std::string_view(evaluation.message))).cast(Type::text), (ruvia::db_expr::value(std::string_view(evaluation.data))).cast(Type::jsonb), (ruvia::db_expr::value(evaluation.silence)).cast(Type::integer), (ruvia::db_expr::value(std::string_view(evaluation.recovery))).cast(Type::text), (ruvia::db_expr::value(evaluation.recoveryWait)).cast(Type::integer), (ruvia::db_expr::value(std::string_view(evaluation.ruleName))).cast(Type::text), (ruvia::db_expr::value(std::string_view(evaluation.deviceCode))).cast(Type::text), (ruvia::db_expr::value(evaluation.occurredAtMs)).cast(Type::big_int) });
    }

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
    const std::array<ruvia::borrowed_text, 13> incomingColumns{ "rule_id", "matched", "record_id", "device_id", "severity", "message", "detail", "silence_duration", "recovery_condition", "recovery_wait_seconds", "rule_name", "device_code", "occurred_at_ms" };
    queuedBuilder.with("incoming", incoming, { .columns_ = incomingColumns })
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
    const std::vector<const service::message::ParsedDeviceMessage*>& messages,
    const std::vector<std::string>& previousData,
    const std::vector<bool>& active
) {
    if (messages.empty()) {
        co_return;
    }
    if (messages.size() != previousData.size() || messages.size() != active.size()) {
        throw std::invalid_argument("alert telemetry batch size mismatch");
    }
    std::vector<const service::message::ParsedDeviceMessage*> relevant;
    std::vector<std::string_view> relevantPrevious;
    relevant.reserve(messages.size());
    relevantPrevious.reserve(messages.size());
    for (std::size_t index = 0; index < messages.size(); ++index) {
        if (active[index]) {
            relevant.push_back(messages[index]);
            relevantPrevious.push_back(previousData[index]);
        }
    }
    if (relevant.empty()) {
        co_return;
    }

    auto evaluationBuilder = telemetryEvaluationQuery(transaction, relevant, relevantPrevious);
    auto rules = co_await evaluationBuilder.get_many<persistence::RuleEvaluation>();
    std::vector<Evaluation> allEvaluations;
    allEvaluations.reserve(rules.size());
    for (auto& row : rules) {
        const auto sequence = static_cast<std::size_t>(row.get<"input_sequence">());
        allEvaluations.push_back(
            evaluation(
                std::move(row),
                service::infra::nextUuidV7(context.template worker_state<service::common::UuidV7State>()),
                relevant.at(sequence)->observedAtMs
            )
        );
    }
    co_await applyEvaluations(transaction, allEvaluations);
}

template <typename Database>
ruvia::task<std::vector<std::string>> AlertEvaluator::recordInputBatch(
    Database& database,
    const std::vector<const service::message::ParsedDeviceMessage*>& values
) {
    using State = persistence::AlertInputStateEntity;
    std::vector<std::string> previous(values.size(), "{}");
    if (values.empty()) {
        co_return previous;
    }
    const auto newer = ruvia::db_tuple({ State::column<"observed_at_ms">().excluded(), State::column<"message_id">().excluded() }) > ruvia::db_tuple({ State::column<"observed_at_ms">().to_expr(), State::column<"message_id">().to_expr() });
    const std::array<std::string_view, 5> stateColumns{ State::column<"device_id">().name(), State::column<"observed_at_ms">().name(), State::column<"message_id">().name(), State::column<"data">().name(), State::column<"previous_data">().name() };
    auto stateBuilder = database.template repository<State>().insert_builder();
    ruvia::db_values_builder stateValues(stateColumns);
    for (const auto* value : values) {
        stateValues.row({ (ruvia::db_expr::value(value->deviceId)).cast(Type::uuid), (ruvia::db_expr::value(value->observedAtMs)).cast(Type::big_int), (ruvia::db_expr::value(value->messageId)).cast(Type::uuid), (ruvia::db_expr::value(value->valuesJson)).cast(Type::jsonb), (ruvia::db_expr::value("{}")).cast(Type::jsonb) });
    }

    const std::array<ruvia::borrowed_text, 1> conflictColumns2{ { State::column<"device_id">().name() } };

    const std::array<ruvia::db_assignment, 4> conflictUpdates4{ { State::column<"previous_data">().set(ruvia::db_expr::case_when({ { newer, State::column<"data">().to_expr() } }, State::column<"previous_data">().to_expr())), State::column<"data">().set(ruvia::db_expr::case_when({ { newer, State::column<"data">().excluded() } }, State::column<"data">().to_expr())), State::column<"observed_at_ms">().set(ruvia::db_expr::greatest({ State::column<"observed_at_ms">().excluded(), State::column<"observed_at_ms">().to_expr() })), State::column<"message_id">().set(ruvia::db_expr::case_when({ { newer, State::column<"message_id">().excluded() } }, State::column<"message_id">().to_expr())) } };
    stateBuilder
        .insert_from(stateColumns, stateValues.query())
        .on_conflict({ .conflict_target_ = conflictColumns2, .update_set_ = conflictUpdates4 })
        .returning({
            { "device_id", (ruvia::db_expr::column(State::column<"device_id">().name())).cast(Type::text) },
            { "message_id", (ruvia::db_expr::column(State::column<"message_id">().name())).cast(Type::text) },
            { "previous_data", (ruvia::db_expr::column(State::column<"previous_data">().name())).cast(Type::text) },
        });
    auto rows = co_await stateBuilder.get_many();
    if (rows.empty()) {
        co_return previous;
    }
    std::unordered_map<std::string_view, std::size_t> byDevice;
    byDevice.reserve(values.size());
    for (std::size_t index = 0; index < values.size(); ++index) {
        byDevice.emplace(values[index]->deviceId, index);
    }
    for (auto& row : rows) {
        const auto it = byDevice.find(row.template get<"device_id">());
        if (it != byDevice.end() && row.template get<"message_id">() == values[it->second]->messageId) {
            previous[it->second] = std::move(row).template take<"previous_data">();
        }
    }
    co_return previous;
}

ruvia::task<void> AlertEvaluator::evaluateTelemetry(ruvia::web_worker_context& context, const std::vector<service::message::StreamMessage>& entries) {
    if (entries.empty()) {
        co_return;
    }
    std::vector<service::message::ParsedDeviceMessage> messages;
    messages.reserve(entries.size());
    for (const auto& entry : entries) {
        messages.push_back(service::message::parsedFrom(entry));
    }
    co_await service::configuration::fenceAcquisition(context, messages);
    std::erase_if(messages, [](const auto& value) {
        return value.historyOnly;
    });
    const auto metadataState = co_await metadata::activity(context, messages);
    if (metadataState.offlineRules) {
        co_await metadata::schedule(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, messages);
    }
    const auto& active = metadataState.devices;
    std::vector<std::size_t> cursorWave;
    cursorWave.reserve(messages.size());
    for (std::size_t index = 0; index < messages.size(); ++index) {
        if (!service::telemetry::contract::isSl651EmptyReport(messages[index])) {
            cursorWave.push_back(index);
        }
    }
    // Keep stream order within a device and acquire input rows in the same
    // order on every worker. Each wave contains at most one sample per device.
    std::ranges::sort(cursorWave, [&](std::size_t left, std::size_t right) {
        return std::tie(messages[left].deviceId, left) < std::tie(messages[right].deviceId, right);
    });
    auto database = ruvia::db(context);
    std::vector<const service::message::ParsedDeviceMessage*> waveMessages;
    std::vector<bool> waveActive;
    while (!cursorWave.empty()) {
        waveMessages.clear();
        waveActive.clear();
        std::size_t pending = 0;
        bool evaluate = false;
        for (const auto index : cursorWave) {
            if (!waveMessages.empty() && waveMessages.back()->deviceId == messages[index].deviceId) {
                cursorWave[pending++] = index;
                continue;
            }
            waveMessages.push_back(&messages[index]);
            waveActive.push_back(active[index]);
            evaluate = evaluate || active[index];
        }
        cursorWave.resize(pending);
        if (!evaluate) {
            (void)co_await recordInputBatch(database, waveMessages);
            continue;
        }
        // The 256-rule SQL limit is not a commit boundary. A failed statement
        // rolls back the inputs, all receipts, rule states, records and outbox.
        co_await database.in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            const auto previous = co_await recordInputBatch(transaction, waveMessages);
            co_await evaluateSamples(context, transaction, waveMessages, previous, waveActive);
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
