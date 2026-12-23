#include "service/features/alert/alert.processor.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <limits>
#include <stdexcept>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/decimal_text.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/expression.h"
#include "service/common/messaging/envelope.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/types/uuid.h"
#include "service/features/alert/alert.entity.h"
#include "service/infra/redis/commands.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/alert/rule/rule.service.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/system/outbox/outbox.tables.entity.h"

namespace service::alert {
namespace {

using Sample = message::ParsedDeviceMessage;
using RuleRow = entities::AlertRuleEntity;
using Record = entities::AlertRecordEntity;
using Device = device::entities::DeviceEntity;
using Cursor = device::entities::TelemetryStateEntity;
using State = persistence::AlertStateEntity;
using Receipt = system::entities::OutboxConsumerReceiptEntity;
using Outbox = system::entities::OutboxEventEntity;
using Type = ruvia::db_data_type;
using Expr = ruvia::db_expr;
using Query = ruvia::db_query;
namespace sql = common::database;

std::string scalarText(const ruvia::json_value& value) {
    if (value.is_string()) {
        return value.get<ruvia::model_string>().value().take_string();
    }
    return std::string(value.view());
}

PointValues pointValues(std::string_view report) {
    PointValues result;
    const auto root = ruvia::json_value::parse(report).value();
    const auto values = root.get<ruvia::json_value>("values").take_value();
    if (values) {
        (void)values->for_each_field([&](std::string_view key, const ruvia::json_value& point) {
            const auto value = point.get<ruvia::json_value>("value").take_value();
            if (value && (value->is_string() || value->is_number() || value->is_boolean())) {
                result.emplace(key, scalarText(*value));
            }
            return true;
        });
    }
    return result;
}

// Preserve integer and decimal precision for ordered thresholds without a
// floating-point round trip (including on Windows where long double is double).
struct Decimal final {
    bool negative;
    std::string_view whole;
    std::string_view fraction;

    static std::optional<Decimal> parse(std::string_view text) {
        const bool minus = text.starts_with('-');
        if (minus) {
            text.remove_prefix(1);
        }
        const auto dot = text.find('.');
        auto whole = text.substr(0, dot);
        auto fraction = dot == std::string_view::npos ? std::string_view{} : text.substr(dot + 1);
        constexpr std::string_view digits = "0123456789";
        if (whole.empty() || whole.find_first_not_of(digits) != std::string_view::npos ||
            (dot != std::string_view::npos && (fraction.empty() || fraction.find_first_not_of(digits) != std::string_view::npos))) {
            return std::nullopt;
        }
        while (whole.starts_with('0')) {
            whole.remove_prefix(1);
        }
        while (fraction.ends_with('0')) {
            fraction.remove_suffix(1);
        }
        return Decimal{ minus && (!whole.empty() || !fraction.empty()), whole, fraction };
    }

    [[nodiscard]] int compare(const Decimal& other) const {
        if (negative != other.negative) {
            return negative ? -1 : 1;
        }
        int order = 0;
        if (whole.size() != other.whole.size()) {
            order = whole.size() > other.whole.size() ? 1 : -1;
        } else if (whole != other.whole) {
            order = whole > other.whole ? 1 : -1;
        } else if (fraction != other.fraction) {
            order = fraction > other.fraction ? 1 : -1;
        }
        return negative ? -order : order;
    }
};

// Compare |current - previous| * 100 >= |previous| * percent exactly.
// Align the sample scales once, then work from the least significant digit.
// The rule limit bounds the multiplier to 64 digits.
bool rateReached(Decimal current, Decimal previous, Decimal percent) {
    if (percent.whole.empty() && percent.fraction.empty()) {
        return true;
    }
    const auto scale = (std::max)(current.fraction.size(), previous.fraction.size());
    const auto width = scale + (std::max)(current.whole.size(), previous.whole.size());
    const auto digit = [](Decimal value, std::size_t places, std::size_t index) {
        if (index < places) {
            const auto offset = places - index - 1;
            return offset < value.fraction.size() ? value.fraction[offset] - '0' : 0;
        }
        const auto offset = index - places;
        return offset < value.whole.size() ? value.whole[value.whole.size() - offset - 1] - '0' : 0;
    };
    // Accumulate the product before carrying. A digit collects at most
    // 64 * 81, independently of the length of a reported number.
    const auto multiplier = percent.whole.size() + percent.fraction.size();
    const auto shift = percent.fraction.size() + 2;
    std::vector<int> difference(width + (std::max)(multiplier, shift) + 1);
    const bool add = current.negative != previous.negative;
    const bool reverse = !add && ((current.compare(previous) < 0) != previous.negative);
    for (std::size_t i = 0; i < width; ++i) {
        const auto a = digit(current, scale, i);
        const auto b = digit(previous, scale, i);
        difference[i + shift] += add ? a + b : reverse ? b - a
                                                       : a - b;
        for (std::size_t j = 0; j < multiplier; ++j) {
            difference[i + j] -= b * digit(percent, percent.fraction.size(), j);
        }
    }
    // Floor division propagates borrows as well as carries; only the sign
    // of the final digit is needed.
    int carry = 0;
    for (const auto value : difference) {
        const int total = value + carry;
        carry = total < 0 ? (total - 9) / 10 : total / 10;
    }
    return carry >= 0;
}

} // namespace

Conditions::Conditions(std::string_view json, bool all) : all_(all) {
    const auto conditions = ruvia::parse_json<AlertConditions>(json).value();
    if (conditions.empty()) {
        throw std::invalid_argument("empty alert conditions");
    }
    for (const auto& entry : conditions) {
        if (const auto* offline = entry.get_if<OfflineCondition>()) {
            const auto& duration = offline->get<"duration">();
            const auto seconds = duration ? ruvia::parse_integer<std::int64_t>(scalarText(*duration)).value() : 300;
            durations_.push_back(seconds * 1000);
        } else if (const auto* threshold = entry.get_if<ThresholdCondition>()) {
            auto& comparison = comparisons_.emplace_back();
            comparison.key = threshold->get<"elementKey">().view();
            comparison.op = threshold->get<"comparison">().view();
            comparison.expected = scalarText(threshold->get<"value">());
            if (const auto& bit = threshold->get<"bitIndex">()) {
                comparison.bit = ruvia::parse_integer<unsigned>(scalarText(*bit)).value();
            }
        } else {
            const auto& change = entry.get<RateOfChangeCondition>();
            auto& comparison = comparisons_.emplace_back();
            comparison.key = change.get<"elementKey">().view();
            const auto& direction = change.get<"changeDirection">();
            comparison.op = direction ? direction->view() : "any";
            if (const auto& rate = change.get<"changeRate">()) {
                comparison.expected = scalarText(*rate);
            }
            if (comparison.expected.empty()) {
                comparison.expected = "0";
            }
            needsPrevious_ = true;
        }
    }
}

bool Conditions::Comparison::matches(const PointValues& sample, const PointValues& previous) const {
    const auto current = sample.find(key);
    if (current == sample.end()) {
        return false;
    }
    std::string_view raw = current->second;
    if (op == "==" || op == "!=") {
        if (bit) {
            const auto number = ruvia::parse_integer<std::int64_t>(raw);
            if (!number) {
                return false;
            }
            raw = ((static_cast<std::uint64_t>(*number) >> *bit) & 1) ? "1" : "0";
        }
        return (op == "==") == (raw == expected);
    }
    const auto value = Decimal::parse(raw);
    if (!value) {
        return false;
    }
    if (op == "rise" || op == "fall" || op == "any") {
        const auto prior = previous.find(key);
        if (prior == previous.end()) {
            return false;
        }
        const auto baseline = Decimal::parse(prior->second);
        if (!baseline || (baseline->whole.empty() && baseline->fraction.empty())) {
            return false;
        }
        const auto order = value->compare(*baseline);
        if ((op == "rise" && order <= 0) || (op == "fall" && order >= 0)) {
            return false;
        }
        return rateReached(*value, *baseline, Decimal::parse(expected).value());
    }
    const auto order = value->compare(Decimal::parse(expected).value());
    if (op == ">") {
        return order > 0;
    }
    if (op == ">=") {
        return order >= 0;
    }
    if (op == "<") {
        return order < 0;
    }
    return order <= 0;
}

Conditions::Result Conditions::evaluate(const PointValues& sample, const PointValues& previous, std::int64_t activityAtMs, std::int64_t nowMs) const {
    Result result{ .matched = all_ };
    // Every offline boundary matters even if another term short-circuits the rule.
    for (const auto duration : durations_) {
        const auto deadline = (std::min)(activityAtMs, (std::numeric_limits<std::int64_t>::max)() - duration) + duration;
        const bool elapsed = activityAtMs <= 0 || deadline <= nowMs;
        result.offlineReached |= elapsed;
        if (!elapsed && (!result.nextOfflineAtMs || deadline < result.nextOfflineAtMs)) {
            result.nextOfflineAtMs = deadline;
        }
        if (elapsed != all_) {
            result.matched = !all_;
        }
    }
    for (const auto& comparison : comparisons_) {
        if (result.matched != all_) {
            break;
        }
        if (comparison.matches(sample, previous) != all_) {
            result.matched = !all_;
        }
    }
    return result;
}

namespace {

void activeRules(auto& query) {
    query.and_where(RuleRow::column<"deleted_at">("r").is_null())
        .and_where(RuleRow::column<"status">("r") == "enabled")
        .and_where(Device::column<"deleted_at">("d").is_null())
        .and_where(Device::column<"status">("d") == "enabled");
}

void selectDefinitions(auto& query) {
    query.select({ { "id", RuleRow::column<"id">("r").to_expr().cast(Type::text) }, { "device_id", RuleRow::column<"device_id">("r").to_expr().cast(Type::text) }, { "version", RuleRow::column<"updated_at">("r").to_expr().cast(Type::text) }, { "conditions", RuleRow::column<"conditions">("r").to_expr().cast(Type::text) }, RuleRow::column<"logic">("r").select() })
        .template join<Device>(ruvia::db_join_type::inner, "d", Device::column<"id">("d") == RuleRow::column<"device_id">("r"));
    activeRules(query);
}

metadata::Rule compile(const persistence::RuleDefinition& row) {
    return { row.get<"id">(), row.get<"version">(), Conditions(row.get<"conditions">(), row.get<"logic">() == "and") };
}

template <typename Context>
ruvia::task<void> refreshMetadata(Context& context) {
    const auto redis = ruvia::redis(context);
    const std::string_view keys[]{ metadata::kRuleDevicesKey, metadata::kOfflineRulesKey, message::telemetry::kAlertRevision };
    static const ruvia::redis_script script(persistence::kRefreshScript);
    for (int attempt = 0; attempt < 4; ++attempt) {
        const auto expected = (co_await redis.get(message::telemetry::kAlertRevision)).value_or("");
        auto query = ruvia::db(context).template repository<RuleRow>().query_builder("r");
        const auto deviceId = RuleRow::column<"device_id">("r").to_expr();
        const auto offline = Expr::call("jsonb_contains", { RuleRow::column<"conditions">("r").to_expr(), Expr::value(R"([{"type":"offline"}])").cast(Type::jsonb) });
        query.select({ { "device_id", deviceId.cast(Type::text) }, { "offline", ruvia::pg_expr::bool_or(offline) } })
            .template join<Device>(ruvia::db_join_type::inner, "d", Device::column<"id">("d").to_expr() == deviceId)
            .add_group_by({ deviceId });
        activeRules(query);
        const auto devices = co_await query.template get_many<persistence::RuleDevice>();
        const auto revision = infra::nextUuidV7(context.template worker_state<common::UuidV7State>());
        std::vector<std::string_view> arguments{ expected, revision, "0" };
        arguments.reserve(devices.size() + 3);
        for (const auto& row : devices) {
            if (row.template get<"offline">()) {
                arguments[2] = "1";
            }
            arguments.emplace_back(row.template get<"device_id">());
        }
        const auto reply = co_await redis.eval_script(script, keys, arguments);
        if (!reply.is_integer()) {
            infra::redis::throwReplyError("refresh alert metadata", reply);
        }
        if (reply.integer()) {
            co_return;
        }
    }
    throw std::runtime_error("alert metadata changed repeatedly during publication");
}

RUVIA_MODEL(Input, RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(message_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(sequence, ruvia::model_string), RUVIA_REQUIRED_FIELD(observed_at_ms, std::int64_t), RUVIA_REQUIRED_FIELD(activity, bool), RUVIA_REQUIRED_FIELD(retransmittable, bool), RUVIA_REQUIRED_FIELD(data, ruvia::json_object));

RUVIA_MODEL(Decision, RUVIA_REQUIRED_FIELD(rule_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(version, ruvia::model_string), RUVIA_REQUIRED_FIELD(matched, bool), RUVIA_REQUIRED_FIELD(occurred_at_ms, std::int64_t), RUVIA_REQUIRED_FIELD(next_offline_at_ms, std::int64_t), RUVIA_OPTIONAL_FIELD(late_detail, ruvia::json_object));

template <typename Row>
Query recordset(const ruvia::model_array<Row>& rows, std::span<const ruvia::pg_source_column> columns) {
    ruvia::pg_query query;
    query.select(Expr::star("batch"))
        .from_function(Expr::call("jsonb_to_recordset", { Expr::value(ruvia::to_json(rows)).cast(Type::jsonb) }), "batch", { .columns_ = columns });
    return std::move(query).take_query();
}

Expr lastActivity(std::string_view table) {
    return Expr::greatest({ Cursor::column<"alert_activity_at_ms">(table).to_expr(), Cursor::column<"last_report_at_ms">(table).to_expr() });
}

// One row per device in a wave. Lock active inputs before advancing the cursor;
// a concurrent rule/device restart cannot restore an obsolete baseline.
auto advanceInputs(ruvia::db_transaction& tx, std::span<const Sample* const> wave, bool withPrevious, bool withActivity) {
    const ruvia::pg_source_column columns[]{ { "device_id", { Type::uuid } }, { "message_id", { Type::uuid } }, { "sequence", { Type::text } }, { "observed_at_ms", { Type::big_int } }, { "activity", { Type::boolean } }, { "retransmittable", { Type::boolean } }, { "data", { Type::jsonb } } };
    bool receipts = false;
    ruvia::model_array<Input> rows;
    rows.resize(wave.size());
    for (std::size_t index = 0; index < wave.size(); ++index) {
        const auto& sample = *wave[index];
        const bool special = sample.protocol == "SL651" || !sample.configurationDigest.empty();
        const bool activity = sample.eventKind == "activity";
        receipts |= special;
        rows[index].set<"device_id">(ruvia::uuid{ sample.deviceId }).set<"message_id">(ruvia::uuid{ sample.messageId }).set<"sequence">(sample.sequence).set<"observed_at_ms">(sample.observedAtMs).set<"activity">(activity).set<"retransmittable">(special).set<"data">(ruvia::json_object::parse(activity ? std::string_view("{}") : std::string_view(sample.valuesJson)).value());
    }
    Query active;
    active.select(RuleRow::column<"id">("r").to_expr()).from(RuleRow::table_name(), "r").join(ruvia::db_join_type::inner, Device::table_name(), "d", Device::column<"id">("d") == RuleRow::column<"device_id">("r")).and_where(RuleRow::column<"device_id">("r").to_expr() == Expr::table_column("input", "device_id")).lock({ .mode_ = ruvia::db_row_lock::share });
    activeRules(active);
    Query admitted;
    admitted.select(Expr::star("input")).from("input").where(ruvia::db_predicate::exists(active));
    auto result = tx.repository<Cursor>().query_builder("advanced");
    result.with("input", recordset(rows, columns)).with("admitted", admitted);
    const auto field = [](std::string_view name) {
        return Expr::table_column("a", name);
    };
    Query candidates;
    const auto empty = Expr::value(std::int64_t{ 0 }).cast(Type::big_int);
    candidates.select({ field("device_id"), field("sequence"), field("observed_at_ms"), Expr::case_when({ { field("activity"), empty } }, field("observed_at_ms")), Expr::case_when({ { field("activity"), Expr::null() } }, field("message_id")), field("data") })
        .from("admitted", "a")
        .add_order_by(field("device_id"));
    if (receipts) {
        Query requested;
        requested.select({ sql::text("alert"), field("message_id") }).from("admitted", "a").where(field("retransmittable").is_true()).add_order_by(field("message_id"));
        auto receipt = tx.repository<Receipt>().insert_builder();
        receipt.insert_from({ "consumer_name", "event_id" }, requested).on_conflict({ .do_nothing_ = true }).returning({ Receipt::column<"event_id">().select() });
        result.with("receipted", receipt);
        candidates.join(ruvia::db_join_type::left, "receipted", "ack", Expr::table_column("ack", "event_id") == field("message_id"))
            .where(field("retransmittable").is_false() || Expr::table_column("ack", "event_id").is_not_null());
    }
    constexpr auto table = Cursor::table_name();
    const auto incomingId = Cursor::column<"alert_message_id">().excluded();
    const auto storedId = Cursor::column<"alert_message_id">(table).to_expr();
    const auto incomingTime = Cursor::column<"alert_observed_at_ms">().excluded();
    const auto storedTime = Cursor::column<"alert_observed_at_ms">(table).to_expr();
    const auto advance = incomingId.is_not_null() && (storedId.is_null() || (ruvia::db_tuple({ incomingTime, incomingId }) > ruvia::db_tuple({ storedTime, storedId })));
    const auto data = Cursor::column<"alert_data">(table).to_expr();
    const auto previous = Cursor::column<"alert_previous_data">(table).to_expr();
    const std::array<ruvia::db_assignment, 6> changes{
        Cursor::column<"alert_sequence">().set_excluded(),
        Cursor::column<"alert_activity_at_ms">().set(Expr::greatest({ Cursor::column<"alert_activity_at_ms">(table).to_expr(), Cursor::column<"alert_activity_at_ms">().excluded() })),
        Cursor::column<"alert_observed_at_ms">().set(Expr::case_when({ { advance, incomingTime } }, storedTime)),
        Cursor::column<"alert_message_id">().set(Expr::case_when({ { advance, incomingId } }, storedId)),
        Cursor::column<"alert_previous_data">().set(Expr::case_when({ { advance, data } }, previous)),
        Cursor::column<"alert_data">().set(Expr::case_when({ { advance, Cursor::column<"alert_data">().excluded() } }, data))
    };
    const std::array<ruvia::borrowed_text, 1> target{ "device_id" };
    const auto fresh = Cursor::column<"alert_sequence">().excluded() > Cursor::column<"alert_sequence">(table).to_expr();
    auto advanced = tx.repository<Cursor>().insert_builder();
    advanced.insert_from({ "device_id", "alert_sequence", "alert_activity_at_ms", "alert_observed_at_ms", "alert_message_id", "alert_data" }, candidates)
        .on_conflict({ .conflict_target_ = target, .update_set_ = changes, .update_where_ = fresh })
        .returning({ { "device_id", Cursor::column<"device_id">().to_expr().cast(Type::text) }, { "alert_message_id", storedId.cast(Type::text) }, { "activity", lastActivity(table) }, { "alert_data", (withActivity ? data : Expr::null()).cast(Type::text) }, { "alert_previous_data", (withPrevious ? previous : Expr::null()).cast(Type::text) } });
    result.with("advanced", advanced).from_cte("advanced").select({ ruvia::db_selection::star("advanced") });
    return result;
}

void decide(ruvia::model_array<Decision>& decisions, const metadata::Rule& rule, std::string_view deviceId, const Conditions::Result& result, std::int64_t occurredAtMs, std::string_view lateDetail = {}) {
    auto& row = decisions.emplace_back();
    row.set<"rule_id">(ruvia::uuid{ rule.id }).set<"device_id">(ruvia::uuid{ deviceId }).set<"version">(rule.version).set<"matched">(result.matched).set<"occurred_at_ms">(occurredAtMs).set<"next_offline_at_ms">(result.nextOfflineAtMs);
    if (!lateDetail.empty()) {
        row.set<"late_detail">(ruvia::json_object::parse(lateDetail).value());
    }
}

// Lock the version actually evaluated by this Worker. A concurrent edit may
// invalidate a decision, but never attach it to a different device or rule.
Query currentRules(const ruvia::model_array<Decision>& decisions) {
    const ruvia::pg_source_column columns[]{ { "rule_id", { Type::uuid } }, { "device_id", { Type::uuid } }, { "version", { Type::text } }, { "matched", { Type::boolean } }, { "occurred_at_ms", { Type::big_int } }, { "next_offline_at_ms", { Type::big_int } }, { "late_detail", { Type::jsonb } } };
    Query selected;
    selected.select({ Expr::star("a"), RuleRow::column<"name">("r").to_expr(), RuleRow::column<"severity">("r").to_expr(), RuleRow::column<"silence_duration">("r").to_expr(), RuleRow::column<"recovery_condition">("r").to_expr(), RuleRow::column<"recovery_wait_seconds">("r").to_expr(), Expr::coalesce({ ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("d").to_expr(), "device_code"), sql::text("") }).as("device_code") })
        .from(recordset(decisions, columns), "a")
        .join(ruvia::db_join_type::inner, RuleRow::table_name(), "r", RuleRow::column<"id">("r").to_expr() == Expr::table_column("a", "rule_id"))
        .join(ruvia::db_join_type::inner, Device::table_name(), "d", Device::column<"id">("d") == RuleRow::column<"device_id">("r"))
        .where(RuleRow::column<"device_id">("r").to_expr() == Expr::table_column("a", "device_id"))
        .and_where(RuleRow::column<"updated_at">("r").to_expr().cast(Type::text) == Expr::table_column("a", "version"))
        .add_order_by(Expr::table_column("a", "device_id"))
        .add_order_by(Expr::table_column("a", "rule_id"))
        .lock({ .mode_ = ruvia::db_row_lock::share });
    activeRules(selected);
    return selected;
}

Expr input(std::string_view key) {
    return Expr::table_column("i", key);
}

Query unresolved(Expr ruleId) {
    Query query;
    query.select(Expr::value(1)).from(Record::table_name(), "record").where(Record::column<"rule_id">("record").to_expr() == ruleId).and_where(Record::column<"status">("record").in({ "active", "acknowledged" }));
    return query;
}

auto persistStates(ruvia::db_transaction& tx, bool due) {
    Query rows;
    rows.select({ input("rule_id"), input("matched"), Expr::case_when({ { input("matched"), Expr::null() } }, Expr::now()), Expr::null_if(input("next_offline_at_ms"), Expr::value(0).cast(Type::big_int)) })
        .from("incoming", "i")
        .add_order_by(input("device_id"))
        .add_order_by(input("rule_id"));
    const auto matched = State::column<"matched">().excluded();
    const auto oldMatch = State::column<"matched">(State::table_name()).to_expr();
    const auto recovery = Expr::case_when({ { matched, Expr::null() }, { oldMatch, Expr::now() } }, Expr::coalesce({ State::column<"recovery_started_at">(State::table_name()).to_expr(), Expr::now() }));
    const auto prior = State::column<"next_offline_at_ms">(State::table_name()).to_expr();
    const auto next = State::column<"next_offline_at_ms">().excluded();
    // A report can arm or bring forward a check, never postpone an existing
    // check. Only its owner can retire it or move it to a later boundary.
    const auto arm = next.is_not_null() && (prior.is_null() || (next < prior));
    const auto deadline = due ? next : Expr::case_when({ { arm, next } }, prior);
    const auto changed = due ? Expr::value(true).is_true() : (oldMatch != matched) || arm || (matched.is_false() && ruvia::db_predicate::exists(unresolved(State::column<"rule_id">(State::table_name()).to_expr())));
    const std::array<ruvia::borrowed_text, 1> target{ "rule_id" };
    const std::array<ruvia::db_assignment, 4> updates{ State::column<"matched">().set_excluded(),
                                                       State::column<"recovery_started_at">().set(recovery),
                                                       State::column<"next_offline_at_ms">().set(deadline),
                                                       State::column<"updated_at">().set_now() };
    auto states = tx.repository<State>().insert_builder();
    states.insert_from({ "rule_id", "matched", "recovery_started_at", "next_offline_at_ms" }, rows)
        .on_conflict({ .conflict_target_ = target, .update_set_ = updates, .update_where_ = changed })
        .returning({ State::column<"rule_id">().select(), State::column<"recovery_started_at">().select() });
    return states;
}

Expr detail() {
    return Expr::coalesce({ input("late_detail"), Cursor::column<"alert_data">("t").to_expr(), Expr::value("{}").cast(Type::jsonb) });
}

auto createRecords(ruvia::db_transaction& tx) {
    Query recent;
    recent.select(Expr::value(1)).from(Record::table_name(), "record").where(Record::column<"rule_id">("record").to_expr() == input("rule_id")).and_where(Record::column<"triggered_at">("record").to_expr() > (Expr::now() - input("silence_duration") * ruvia::pg_expr::interval("1 second")));
    Query rows;
    rows.select({ Expr::call("gen_random_uuid"), input("rule_id"), input("device_id"), input("severity"), sql::text("active"), Expr::call("concat", { input("name"), sql::text(" 触发告警") }), detail(), Expr::now() })
        .from("incoming", "i")
        .join(ruvia::db_join_type::left, Cursor::table_name(), "t", Cursor::column<"device_id">("t").to_expr() == input("device_id"))
        .where(input("matched").is_true())
        .and_where(ruvia::db_predicate::not_exists(unresolved(input("rule_id"))))
        .and_where(ruvia::db_predicate::not_exists(recent));
    auto created = tx.repository<Record>().insert_builder();
    created.insert_from({ "id", "rule_id", "device_id", "severity", "status", "message", "detail", "triggered_at" }, rows)
        .on_conflict({ .do_nothing_ = true })
        .returning({ Record::column<"id">().select(), Record::column<"rule_id">().select() });
    return created;
}

auto resolveRecords(ruvia::db_transaction& tx) {
    const auto recovery = input("recovery_condition");
    const auto started = Expr::table_column("states", "recovery_started_at");
    const auto second = ruvia::pg_expr::interval("1 second");
    const auto reverse = (recovery == "reverse") && (started <= (Expr::now() - input("recovery_wait_seconds") * second));
    const auto suffix = Expr::call("substring", { recovery, sql::integer(6) });
    const auto automaticSeconds = Expr::case_when({ { ruvia::pg_expr::regex(recovery, "^auto_[0-9]{1,9}$"), suffix.cast(Type::integer) }, { recovery == "auto_", sql::integer(0) } });
    const auto automatic = Record::column<"triggered_at">("record").to_expr() <= (Expr::now() - automaticSeconds * second);
    auto resolved = tx.repository<Record>().update_builder("record");
    resolved.set(Record::column<"status">().set("resolved")).set(Record::column<"resolved_at">().set_now()).set(Record::column<"updated_at">().set_now());
    ruvia::pg_write_query_builder(resolved).update_from_cte("incoming", "i").builder().join_cte(ruvia::db_join_type::inner, "states", "states", Expr::table_column("states", "rule_id") == input("rule_id")).and_where(input("matched").is_false()).and_where(Record::column<"rule_id">("record").to_expr() == input("rule_id")).and_where(Record::column<"status">("record").in({ "active", "acknowledged" })).and_where(reverse || automatic).returning({ Record::column<"id">("record").select(), { "rule_id", input("rule_id") } });
    return resolved;
}

auto applyDecisions(ruvia::db_transaction& tx, const ruvia::model_array<Decision>& decisions, bool due) {
    Query changes;
    changes.select({ sql::text("device.alert.triggered").as("event_type"), sql::text("active").as("status"), Expr::column("id"), Expr::column("rule_id") }).from("created");
    Query recovered;
    recovered.select({ sql::text("device.alert.resolved"), sql::text("resolved"), Expr::column("id"), Expr::column("rule_id") }).from("resolved");
    changes.combine(ruvia::db_set_operation::union_all, recovered);
    const auto status = Expr::table_column("changes", "status");
    const auto alert = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), Expr::table_column("changes", "id"), sql::text("ruleId"), input("rule_id"), sql::text("ruleName"), input("name"), sql::text("severity"), input("severity"), sql::text("status"), status });
    const auto data = ruvia::pg_expr::jsonb_build_object({ sql::text("alert"), alert, sql::text("values"), detail() });
    const auto payload = ruvia::pg_expr::jsonb_build_object({ sql::text("device_code"), input("device_code"), sql::text("data"), data });
    Query events;
    events.select({ Expr::call("gen_random_uuid"), Expr::table_column("changes", "event_type"), sql::text("alert"), input("device_id").cast(Type::text), status, sql::integer(1), payload, Expr::call("to_timestamp", { input("occurred_at_ms").cast(Type::double_) / 1000.0 }) })
        .from("changes")
        .join(ruvia::db_join_type::inner, "incoming", "i", Expr::table_column("changes", "rule_id") == input("rule_id"))
        .join(ruvia::db_join_type::left, Cursor::table_name(), "t", Cursor::column<"device_id">("t").to_expr() == input("device_id"));
    auto outbox = tx.repository<Outbox>().insert_builder();
    outbox.with("incoming", currentRules(decisions)).with("states", persistStates(tx, due)).with("created", createRecords(tx)).with("resolved", resolveRecords(tx)).with("changes", changes).insert_from({ "id", "event_type", "aggregate_type", "aggregate_id", "action", "schema_version", "payload", "occurred_at" }, events);
    return outbox;
}

struct WaveEntry final {
    const metadata::DeviceRules* rules;
    std::vector<const Sample*> samples;
};

using Wave = std::map<std::string_view, WaveEntry, std::less<>>;

ruvia::task<void> evaluateWave(ruvia::db_transaction& tx, const Wave& devices, std::size_t index, std::span<const Sample* const> wave, bool withPrevious, bool withActivity) {
    const auto query = advanceInputs(tx, wave, withPrevious, withActivity);
    const auto cursors = co_await query.get_many<persistence::Cursor>();
    const auto now = message::utcNowMilliseconds();
    ruvia::model_array<Decision> decisions;
    constexpr std::size_t batchSize = 256;
    for (const auto& row : cursors) {
        const auto& device = devices.at(row.get<"device_id">());
        const auto& sample = *device.samples[index];
        const bool activity = sample.eventKind == "activity";
        const bool late = !activity && row.get<"alert_message_id">() != sample.messageId;
        const auto current = device.rules->values ? pointValues(activity ? row.get<"alert_data">() : sample.valuesJson) : PointValues{};
        const auto previous = !late && device.rules->previous ? pointValues(row.get<"alert_previous_data">()) : PointValues{};
        for (const auto& rule : device.rules->entries) {
            if (activity && !rule.conditions.usesOffline()) {
                continue;
            }
            const auto result = rule.conditions.evaluate(current, previous, row.get<"activity">(), now);
            decide(decisions, rule, sample.deviceId, result, sample.observedAtMs, late ? std::string_view(sample.valuesJson) : std::string_view{});
            if (decisions.size() == batchSize) {
                (void)co_await applyDecisions(tx, decisions, false).execute();
                decisions.clear();
            }
        }
    }
    if (!decisions.empty()) {
        (void)co_await applyDecisions(tx, decisions, false).execute();
    }
}

ruvia::task<void> evaluateDue(ruvia::db_transaction& tx) {
    const auto now = message::utcNowMilliseconds();
    const auto next = State::column<"next_offline_at_ms">("s");
    // Bound the candidate set using the deadline index, then take locks in
    // the same device/rule order as telemetry, not in wall-clock order.
    Query due;
    const auto deadline = State::column<"next_offline_at_ms">();
    due.select(State::column<"rule_id">().to_expr()).from(State::table_name()).where(deadline.is_not_null()).and_where(deadline.to_expr() <= now).add_order_by(deadline.to_expr()).add_order_by(State::column<"rule_id">().to_expr()).limit(256);
    auto query = tx.repository<RuleRow>().query_builder("r");
    selectDefinitions(query);
    query.join<State>(ruvia::db_join_type::inner, "s", State::column<"rule_id">("s") == RuleRow::column<"id">("r"))
        .and_where(State::column<"rule_id">("s").in(due))
        .and_where(next.to_expr() <= now)
        .order_by(RuleRow::column<"device_id">("r").asc())
        .add_order_by(RuleRow::column<"id">("r").asc())
        .lock({ .mode_ = ruvia::db_row_lock::update });
    const auto rules = co_await query.get_many<persistence::RuleDefinition>();
    if (rules.empty()) {
        co_return;
    }

    // Read after acquiring the locks: a report which committed while this
    // transaction waited must be visible to the deadline recheck.
    std::vector<std::string_view> ids;
    ids.reserve(rules.size());
    for (const auto& rule : rules) {
        ids.push_back(rule.get<"device_id">());
    }
    auto cursors = tx.repository<Cursor>().query_builder("t");
    cursors.select({ { "device_id", Cursor::column<"device_id">("t").to_expr().cast(Type::text) }, { "alert_message_id", Cursor::column<"alert_message_id">("t").to_expr().cast(Type::text) }, { "activity", lastActivity("t") }, { "alert_data", Cursor::column<"alert_data">("t").to_expr().cast(Type::text) }, { "alert_previous_data", Cursor::column<"alert_previous_data">("t").to_expr().cast(Type::text) } })
        .where(Cursor::column<"device_id">("t").in(ids));
    const auto rows = co_await cursors.get_many<persistence::Cursor>();
    std::map<std::string_view, const persistence::Cursor*, std::less<>> states;
    for (const auto& row : rows) {
        states.emplace(row.get<"device_id">(), &row);
    }
    ruvia::model_array<Decision> decisions;
    const std::array<std::string_view, 2> columns{ "rule_id", "deadline" };
    ruvia::db_values_builder postponed(columns);
    bool rescheduled = false;
    for (const auto& definition : rules) {
        const auto rule = compile(definition);
        const auto& id = definition.get<"device_id">();
        const auto found = states.find(id);
        const auto* state = found == states.end() ? nullptr : found->second;
        const auto activity = state ? state->get<"activity">() : 0;
        const auto result = rule.conditions.evaluate(state && rule.conditions.usesValues() ? pointValues(state->get<"alert_data">()) : PointValues{}, state && rule.conditions.needsPrevious() ? pointValues(state->get<"alert_previous_data">()) : PointValues{}, activity, now);
        if (result.offlineReached) {
            decide(decisions, rule, id, result, now);
        } else {
            postponed.row({ sql::uuid(rule.id), Expr::value(result.nextOfflineAtMs).cast(Type::big_int) });
            rescheduled = true;
        }
    }
    if (rescheduled) {
        auto update = tx.repository<State>().update_builder("s");
        update.with("postponed", postponed).set(State::column<"next_offline_at_ms">().set(Expr::table_column("p", "deadline")));
        ruvia::pg_write_query_builder(update).update_from_cte("postponed", "p").builder().where(State::column<"rule_id">("s").to_expr() == Expr::table_column("p", "rule_id"));
        (void)co_await update.execute();
    }
    if (!decisions.empty()) {
        (void)co_await applyDecisions(tx, decisions, true).execute();
    }
}

} // namespace

ruvia::task<void> metadata::loadRules(ruvia::web_worker_context& context, std::string_view revision) {
    auto& cache = context.worker_state<RuleCache>();
    if (cache.rules && cache.revision == revision) {
        co_return;
    }
    auto query = ruvia::db(context).repository<RuleRow>().query_builder("r");
    selectDefinitions(query);
    query.order_by(RuleRow::column<"device_id">("r").asc()).add_order_by(RuleRow::column<"id">("r").asc());
    const auto rows = co_await query.get_many<persistence::RuleDefinition>();
    auto rules = std::make_shared<RuleCache::Index>();
    for (const auto& row : rows) {
        auto& device = (*rules)[row.get<"device_id">()];
        const auto& rule = device.entries.emplace_back(compile(row));
        device.offline |= rule.conditions.usesOffline();
        device.values |= rule.conditions.usesValues();
        device.previous |= rule.conditions.needsPrevious();
    }
    cache.revision = revision;
    cache.rules = std::move(rules);
}

ruvia::task<void> metadata::refresh(ruvia::web_worker_context& context) {
    return refreshMetadata(context);
}

common::AlertControlPort controlPort() {
    return common::AlertControlPort{ .refresh = &refreshMetadata<ruvia::context> };
}

ruvia::task<void> AlertEvaluator::evaluateTelemetry(ruvia::web_worker_context& context, std::span<const Sample* const> messages, bool offlineRules) {
    if (messages.empty()) {
        co_return;
    }
    // Hold this immutable Worker snapshot until all its transactions complete.
    const auto rules = context.worker_state<metadata::RuleCache>().rules;
    if (!rules) {
        throw std::logic_error("alert rule index not loaded");
    }
    Wave devices;
    bool withPrevious = false;
    for (const auto* sample : messages) {
        const auto found = rules->find(sample->deviceId);
        if (found == rules->end()) {
            continue;
        }
        const auto& deviceRules = found->second;
        if (sample->eventKind == "activity" && (!offlineRules || !deviceRules.offline)) {
            continue;
        }
        withPrevious |= deviceRules.previous;
        devices.try_emplace(found->first, WaveEntry{ &deviceRules, {} }).first->second.samples.push_back(sample);
    }
    auto database = ruvia::db(context);
    std::vector<const Sample*> wave;
    wave.reserve(devices.size());
    for (std::size_t index = 0; !devices.empty(); ++index) {
        wave.clear();
        bool withActivity = false;
        for (const auto& [id, device] : devices) {
            const auto* sample = device.samples[index];
            wave.push_back(sample);
            withActivity |= sample->eventKind == "activity";
        }
        // Chunking rule decisions never creates a second commit boundary.
        co_await database.in_transaction([&](ruvia::db_transaction& tx) {
            return evaluateWave(tx, devices, index, wave, withPrevious, withActivity);
        });
        std::erase_if(devices, [index](const auto& entry) {
            return entry.second.samples.size() == index + 1;
        });
    }
}

ruvia::task<std::optional<std::int64_t>> AlertEvaluator::nextOfflineDeadline(ruvia::web_worker_context& context) {
    auto query = ruvia::db(context).repository<State>().query_builder();
    const auto deadline = State::column<"next_offline_at_ms">();
    query.select({ deadline.select() }).where(deadline.is_not_null()).order_by(deadline.asc()).limit(1);
    co_return co_await query.get_scalar<std::int64_t>();
}

ruvia::task<void> AlertEvaluator::evaluateOfflineDue(ruvia::web_worker_context& context) {
    return ruvia::db(context).in_transaction(evaluateDue);
}

} // namespace service::alert
