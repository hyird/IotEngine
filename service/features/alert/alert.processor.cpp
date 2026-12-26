#include "service/features/alert/alert.processor.h"

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <utility>

#include <ruvia/db_pg_repository.h>
#include <ruvia/decimal_text.h>
#include <ruvia/json_builder.h>

#include "service/common/database/expression.h"
#include "service/entities/alert.entity.h"
#include "service/entities/device.entity.h"
#include "service/entities/outbox.entity.h"
#include "service/features/alert/alert.entity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/alert/rule/rule.service.h"

namespace service::alert {
namespace {

using RuleRow = service::entities::AlertRuleEntity;
using Record = service::entities::AlertRecordEntity;
using Device = service::entities::DeviceEntity;
using Outbox = service::entities::OutboxEventEntity;
using Type = ruvia::db_data_type;
using Expr = ruvia::db_expr;
using Query = ruvia::db_query;
namespace sql = common::database;

std::string scalarText(const ruvia::json_value& value) {
    if (value.is_string()) {
        return value.get<std::string>().value();
    }
    return std::string(value.view());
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
            const auto& value = threshold->get<"value">();
            comparison.expected = scalarText(value);
            comparison.numeric = value.is_number();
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

std::vector<std::string_view> Conditions::keys() const {
    std::vector<std::string_view> result;
    result.reserve(comparisons_.size());
    for (const auto& comparison : comparisons_) {
        result.emplace_back(comparison.key);
    }
    return result;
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
        // 数字阈值按十进制比较，不丢失大整数精度；字符串阈值保留前导零等原文语义。
        bool equal = raw == expected;
        if (!equal && numeric) {
            const auto actual = Decimal::parse(raw);
            const auto target = Decimal::parse(expected);
            equal = actual && target && actual->compare(*target) == 0;
        }
        return (op == "==") == equal;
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

RUVIA_MODEL(Detail, RUVIA_REQUIRED_FIELD(values, ruvia::model_map<message::telemetry::FramePoint>));

ruvia::json_value detailOf(std::span<const telemetry::FramePtr> frames) {
    Detail detail;
    auto& values = detail.ensure<"values">();
    for (const auto& frame : frames) {
        for (std::uint32_t ordinal = 0; ordinal < frame->size(); ++ordinal) {
            const telemetry::Reading reading{ frame, ordinal };
            values.insert_or_assign(reading.point().get<"id">().view(), message::telemetry::framePoint(reading));
        }
    }
    return ruvia::json_value::from(detail);
}

Expr deviceCode() {
    return Expr::coalesce({ ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("d").to_expr(), "device_code"), sql::text("") });
}

ruvia::db_predicate enabled() {
    return RuleRow::column<"deleted_at">("r").is_null() && (RuleRow::column<"status">("r") == "enabled") &&
        Device::column<"deleted_at">("d").is_null() && (Device::column<"status">("d") == "enabled");
}

void selectDefinitions(auto& query) {
    query.select({ { "id", RuleRow::column<"id">("r").to_expr().cast(Type::text) }, { "device_id", RuleRow::column<"device_id">("r").to_expr().cast(Type::text) }, { "device_code", deviceCode() }, { "version", RuleRow::column<"updated_at">("r").to_expr().cast(Type::text) }, RuleRow::column<"name">("r").select(), RuleRow::column<"severity">("r").select(), { "conditions", RuleRow::column<"conditions">("r").to_expr().cast(Type::text) }, RuleRow::column<"logic">("r").select(), RuleRow::column<"silence_duration">("r").select(), RuleRow::column<"recovery_condition">("r").select(), RuleRow::column<"recovery_wait_seconds">("r").select() })
        .template join<Device>(ruvia::db_join_type::inner, "d", Device::column<"id">("d") == RuleRow::column<"device_id">("r"))
        .and_where(enabled());
}

Rule compile(const persistence::RuleDefinition& row) {
    Rule rule{ .id = row.get<"id">(), .version = row.get<"version">(), .name = row.get<"name">(), .severity = row.get<"severity">(), .silenceMs = std::int64_t{ row.get<"silence_duration">() } * 1000, .reverseWaitMs = {}, .automaticMs = {}, .conditions = Conditions(row.get<"conditions">(), row.get<"logic">() == "and") };
    constexpr std::string_view automatic = "auto_";
    const std::string_view recovery = row.get<"recovery_condition">();
    if (recovery == "reverse") {
        rule.reverseWaitMs = std::int64_t{ row.get<"recovery_wait_seconds">() } * 1000;
    } else if (recovery == automatic) {
        rule.automaticMs = 0;
    } else if (recovery.starts_with(automatic)) {
        if (const auto seconds = ruvia::parse_integer<std::int64_t>(recovery.substr(automatic.size()))) {
            rule.automaticMs = *seconds * 1000;
        }
    }
    return rule;
}

Expr field(std::string_view name) {
    return Expr::table_column("i", name);
}

ruvia::db_predicate matchesBinding() {
    return (RuleRow::column<"id">("r").to_expr() == field("rule_id")) &&
        (RuleRow::column<"device_id">("r").to_expr() == field("device_id")) &&
        (RuleRow::column<"updated_at">("r").to_expr().cast(Type::text) == field("version"));
}

RUVIA_MODEL(Binding, RUVIA_REQUIRED_FIELD(rule_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(device_id, ruvia::uuid), RUVIA_REQUIRED_FIELD(version, ruvia::model_string));

// 改绑不能继承另一设备的活动告警或静默期；也不能让旧目录读到已改绑规则的新进度。
ruvia::task<void> loadProgress(ruvia::db_executor database, const ruvia::model_array<Binding>& missing, AlertEngine::ProgressMap& progress) {
    const ruvia::pg_source_column columns[]{ { "rule_id", { Type::uuid } }, { "device_id", { Type::uuid } }, { "version", { Type::text } } };
    auto query = database.repository<Record>().query_builder("a");
    const auto triggered = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, Expr::max(Record::column<"triggered_at">("a").to_expr())) * 1000;
    query.select({ { "rule_id", Record::column<"rule_id">("a").to_expr().cast(Type::text) }, { "triggered", triggered.cast(Type::big_int) }, { "open", ruvia::pg_expr::bool_or(Record::column<"status">("a").in({ "active", "acknowledged" })) } })
        .join<RuleRow>(ruvia::db_join_type::inner, "r", (Record::column<"rule_id">("a") == RuleRow::column<"id">("r")) && (Record::column<"device_id">("a") == RuleRow::column<"device_id">("r")))
        .join<Device>(ruvia::db_join_type::inner, "d", Device::column<"id">("d") == RuleRow::column<"device_id">("r"))
        .and_where(enabled())
        .add_group_by({ Record::column<"rule_id">("a").to_expr() });
    ruvia::pg_query_builder(query).join_function(ruvia::pg_join_type::inner, telemetry::persistence::records(missing), "i", matchesBinding(), { .columns_ = columns });
    const auto rows = co_await query.get_many<persistence::RuleProgress>();
    for (const auto& key : missing) {
        progress.try_emplace(key.get<"rule_id">().to_string());
    }
    for (const auto& row : rows) {
        progress.at(row.get<"rule_id">()) = { .open = row.get<"open">(), .triggeredAt = row.get<"triggered">(), .clearedAt = {} };
    }
}

Query incoming(const ruvia::model_array<persistence::TransitionRow>& rows) {
    const ruvia::pg_source_column columns[]{ { "id", { Type::uuid } }, { "event_id", { Type::uuid } }, { "rule_id", { Type::uuid } }, { "device_id", { Type::uuid } }, { "version", { Type::text } }, { "severity", { Type::text } }, { "message", { Type::text } }, { "detail", { Type::jsonb } }, { "payload", { Type::jsonb } }, { "at", { Type::big_int } }, { "occurred", { Type::big_int } } };
    ruvia::pg_query query;
    // 触发和恢复持有相同的共享锁。配置更新先提交时，等待中的旧批次也要按新行复核。
    const ruvia::borrowed_text locked[]{ "r", "d" };
    query.select(Expr::star("i"))
        .from_function(telemetry::persistence::records(rows), "i", { .columns_ = columns })
        .join(ruvia::db_join_type::inner, RuleRow::table_name(), "r", matchesBinding())
        .join(ruvia::db_join_type::inner, Device::table_name(), "d", Device::column<"id">("d").to_expr() == field("device_id"))
        .and_where(enabled())
        .and_where(deviceCode() == ruvia::pg_expr::json_get_text(field("payload"), "device_code"))
        .add_order_by(field("rule_id"))
        .lock({ .mode_ = ruvia::pg_row_lock::share, .tables_ = locked });
    return std::move(query).take_query();
}

} // namespace

PointValues pointValues(const DeviceRules& rules, const std::map<std::string, telemetry::Reading, std::less<>>& points) {
    PointValues result;
    for (const auto& key : rules.keys) {
        const auto found = points.find(key);
        if (found == points.end()) {
            continue;
        }
        const auto token = found->second.value();
        if (token.empty()) {
            continue;
        }
        if (token.front() == '"') {
            if (token.size() >= 2 && token.back() == '"' && token.find('\\') == std::string_view::npos) {
                result.emplace(key, token.substr(1, token.size() - 2));
            } else {
                result.emplace(key, ruvia::parse_json<ruvia::model_string>(token).value().take_string());
            }
        } else if (token.front() != 'n' && token.front() != '{' && token.front() != '[') {
            result.emplace(key, token);
        }
    }
    return result;
}

Transition Rule::advance(Progress& progress, bool matched, std::int64_t nowMs) const {
    if (matched) {
        progress.clearedAt.reset();
        if (progress.open || (progress.triggeredAt && nowMs - progress.triggeredAt < silenceMs)) {
            return Transition::none;
        }
        progress.open = true;
        progress.triggeredAt = nowMs;
        return Transition::trigger;
    }
    if (!progress.clearedAt) {
        progress.clearedAt = nowMs;
    }
    const bool recovered = (reverseWaitMs && nowMs - *progress.clearedAt >= *reverseWaitMs) || (automaticMs && nowMs - progress.triggeredAt >= *automaticMs);
    if (!progress.open || !recovered) {
        return Transition::none;
    }
    progress.open = false;
    return Transition::resolve;
}

void AlertBatch::add(Transition transition, const Rule& rule, std::string_view deviceId, std::string_view deviceCode, const ruvia::json_value& detail, std::int64_t nowMs, std::int64_t occurredAtMs) {
    const bool triggered = transition == Transition::trigger;
    const ruvia::uuid id{ infra::nextUuidV7(uuids_) };
    const std::string_view status = triggered ? "active" : "resolved";
    const auto payload = ruvia::mutable_json::object()
                             .set("device_code", deviceCode)
                             .set("data", ruvia::mutable_json::object().set("alert", ruvia::mutable_json::object().set("id", id.to_string()).set("ruleId", rule.id).set("ruleName", rule.name).set("severity", rule.severity).set("status", status)).set("values", ruvia::mutable_json(detail)));
    const auto position = transitions_[rule.id]++;
    if (position == waves_.size()) {
        waves_.emplace_back();
    }
    auto& wave = waves_[position];
    auto& row = (triggered ? wave.triggered : wave.resolved).emplace_back();
    row.set<"id">(id).set<"event_id">(ruvia::uuid{ infra::nextUuidV7(uuids_) }).set<"rule_id">(ruvia::uuid{ rule.id }).set<"device_id">(ruvia::uuid{ deviceId }).set<"version">(rule.version).set<"severity">(rule.severity).set<"message">(rule.name + " 触发告警").set<"detail">(detail.get<ruvia::json_value>().value()).set<"payload">(payload.to_json_value()).set<"at">(nowMs).set<"occurred">(occurredAtMs);
}

std::int64_t AlertBatch::defer(DeferredRules& rules, std::int64_t retryAt, std::int64_t splitAt) const {
    const auto due = transitions_.size() > 1 ? splitAt : retryAt;
    for (const auto& [id, count] : transitions_) {
        rules.insert_or_assign(id, due);
    }
    return due;
}

ruvia::task<std::optional<std::string>> AlertBatch::committedIds(ruvia::db_executor database) const {
    // 只在流水线回包丢失时复核。原事务写入前已对规则加共享锁；
    // 先等其完成，再按本次尝试独有的事件 ID 读出实际触发或恢复的记录。
    std::vector<std::string_view> rules;
    rules.reserve(transitions_.size());
    for (const auto& [id, count] : transitions_) {
        rules.push_back(id);
    }
    auto oneShot = database.with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot);
    auto wait = oneShot.repository<RuleRow>().query_builder();
    wait.select({ RuleRow::column<"id">().select() }).where(RuleRow::column<"id">().in(rules)).order_by(RuleRow::column<"id">().asc()).lock({ .mode_ = ruvia::db_row_lock::update });
    (void)co_await wait.get_raw_many();
    std::vector<ruvia::uuid> events;
    for (const auto& wave : waves_) {
        for (const auto* rows : { &wave.triggered, &wave.resolved }) {
            for (const auto& row : *rows) {
                events.push_back(row.get<"event_id">());
            }
        }
    }
    auto query = oneShot.repository<Outbox>().query_builder();
    const auto data = ruvia::pg_expr::json_get(Outbox::column<"payload">().to_expr(), "data");
    query.select(ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(data, "alert"), "id"), "record_id").where(Outbox::column<"id">().in(events));
    std::optional<std::string> ids;
    for (const auto& id : co_await query.get_scalars<std::string>()) {
        if (!ids) {
            ids.emplace();
        } else {
            ids->push_back(',');
        }
        ids->append(id);
    }
    co_return ids;
}

void AlertBatch::appendEvents(ruvia::db_pipeline& pipeline, Events& events) {
    // 只返回实际写入的告警 ID。恢复用原记录的 ID，不能用本批生成的事件 ID。
    const auto data = ruvia::pg_expr::json_get(Outbox::column<"payload">().to_expr(), "data");
    events.returning({ { "record_id", ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(data, "alert"), "id") } });
    pipeline.query(events.query());
}

void AlertBatch::trigger(Events& events, Records& records, const Rows& rows) {
    Query created;
    created.select({ field("id"), field("rule_id"), field("device_id"), field("severity"), sql::text("active"), field("message"), field("detail"), telemetry::persistence::timestamp(field("at")) }).from("incoming", "i");
    records.insert_from({ "id", "rule_id", "device_id", "severity", "status", "message", "detail", "triggered_at" }, created).on_conflict(ruvia::db_do_nothing{}).returning({ Record::column<"id">().select() });
    Query outbox;
    outbox.select({ field("event_id"), sql::text("device.alert.triggered"), sql::text("alert"), field("device_id").cast(Type::text), sql::text("active"), sql::integer(1), field("payload"), telemetry::persistence::timestamp(field("occurred")) })
        .from("created")
        .join(ruvia::db_join_type::inner, "incoming", "i", field("id") == Expr::table_column("created", "id"));
    events.with("incoming", incoming(rows)).with("created", records).insert_from({ "id", "event_type", "aggregate_type", "aggregate_id", "action", "schema_version", "payload", "occurred_at" }, outbox);
}

// 恢复原告警记录；触发和恢复可能跨越重启或者连接交接。
void AlertBatch::resolve(Events& events, Records& records, const Rows& rows) {
    records.set(Record::column<"status">().set("resolved")).set(Record::column<"resolved_at">().set_now()).set(Record::column<"updated_at">().set_now());
    ruvia::pg_write_query_builder(records).update_from_cte("incoming", "i");
    records.where(Record::column<"rule_id">("record").to_expr() == field("rule_id"))
        .and_where(Record::column<"device_id">("record").to_expr() == field("device_id"))
        .and_where(Record::column<"status">("record").in({ "active", "acknowledged" }))
        .returning({ Record::column<"id">("record").select(), { "event_id", field("event_id") } });
    Query outbox;
    const auto id = Expr::call("to_jsonb", { Expr::table_column("resolved", "id") });
    outbox.select({ field("event_id"), sql::text("device.alert.resolved"), sql::text("alert"), field("device_id").cast(Type::text), sql::text("resolved"), sql::integer(1), ruvia::pg_expr::jsonb_set(field("payload"), { "data", "alert", "id" }, id), telemetry::persistence::timestamp(field("occurred")) })
        .from("resolved")
        .join(ruvia::db_join_type::inner, "incoming", "i", field("event_id") == Expr::table_column("resolved", "event_id"));
    events.with("incoming", incoming(rows)).with("resolved", records).insert_from({ "id", "event_type", "aggregate_type", "aggregate_id", "action", "schema_version", "payload", "occurred_at" }, outbox);
}

ruvia::task<std::shared_ptr<const RuleIndex>> loadRules(ruvia::db_transaction& database) {
    auto rules = std::make_shared<RuleIndex>();
    auto query = database.repository<RuleRow>().query_builder("r");
    selectDefinitions(query);
    for (const auto& row : co_await query.get_many<persistence::RuleDefinition>()) {
        auto& device = (*rules)[row.get<"device_id">()];
        const auto& rule = device.entries.emplace_back(compile(row));
        device.deviceCode = row.get<"device_code">();
        for (const auto key : rule.conditions.keys()) {
            if (std::ranges::find(device.keys, key) == device.keys.end()) {
                device.keys.emplace_back(key);
            }
        }
        device.previous |= rule.conditions.needsPrevious();
        device.offline |= rule.conditions.usesOffline();
    }
    co_return rules;
}

bool DeviceRules::retains(const DeviceRules& prior, const Rule& rule) const {
    return deviceCode == prior.deviceCode && std::ranges::any_of(prior.entries, [&](const Rule& previousRule) {
               return previousRule.id == rule.id && previousRule.version == rule.version;
           });
}

void AlertEngine::bind(const std::shared_ptr<const RuleIndex>& rules) {
    if (rules_ == rules) {
        return;
    }
    if (progress_.empty()) {
        rules_ = rules;
        return;
    }
    // 只有内容未变的规则保留触发进度。
    AlertEngine::ProgressMap kept;
    for (const auto& [id, device] : *rules) {
        const auto previous = rules_->find(id);
        if (previous == rules_->end()) {
            continue;
        }
        for (const auto& rule : device.entries) {
            if (device.retains(previous->second, rule)) {
                if (auto progress = progress_.extract(rule.id)) {
                    kept.insert(std::move(progress));
                }
            }
        }
    }
    progress_ = std::move(kept);
    rules_ = rules;
}

const DeviceRules* AlertEngine::find(std::string_view deviceId) const {
    const auto found = rules_->find(deviceId);
    return found == rules_->end() ? nullptr : &found->second;
}

void AlertEngine::forget(std::string_view deviceId) {
    if (const auto* rules = find(deviceId)) {
        for (const auto& rule : rules->entries) {
            progress_.erase(rule.id);
        }
    }
}

ruvia::task<void> AlertEngine::prepare(ruvia::db_executor database, std::span<const std::string_view> deviceIds) {
    ruvia::model_array<Binding> missing;
    for (const auto id : deviceIds) {
        if (const auto* rules = find(id)) {
            for (const auto& rule : rules->entries) {
                if (!progress_.contains(rule.id)) {
                    missing.emplace_back().set<"rule_id">(ruvia::uuid{ rule.id }).set<"device_id">(ruvia::uuid{ id }).set<"version">(rule.version);
                }
            }
        }
    }
    if (!missing.empty()) {
        co_await loadProgress(database, missing, progress_);
    }
}

std::optional<std::int64_t> AlertEngine::evaluate(const DeviceRules& rules, std::string_view deviceId, const PointValues& previous, const telemetry::DeviceState& state, std::int64_t occurredAtMs, std::int64_t now, std::span<const telemetry::FramePtr> frames, AlertBatch& batch, const DeferredRules* deferred) {
    const auto current = pointValues(rules, state.points);
    std::optional<std::int64_t> next;
    const auto schedule = [&](std::int64_t due) {
        if (due > now && (!next || due < *next)) {
            next = due;
        }
    };
    std::optional<ruvia::json_value> detail;
    for (const auto& rule : rules.entries) {
        if ((frames.empty() && !rule.conditions.usesOffline()) || (deferred && deferred->contains(rule.id))) {
            continue;
        }
        const auto result = rule.conditions.evaluate(current, previous, state.reported, now);
        auto& progress = progress_.at(rule.id);
        const auto transition = rule.advance(progress, result.matched, now);
        if (rule.conditions.usesOffline()) {
            schedule(result.nextOfflineAtMs);
            if (result.matched && !progress.open) {
                schedule(progress.triggeredAt + rule.silenceMs);
            } else if (!result.matched && progress.open) {
                if (rule.reverseWaitMs) {
                    schedule(*progress.clearedAt + *rule.reverseWaitMs);
                }
                if (rule.automaticMs) {
                    schedule(progress.triggeredAt + *rule.automaticMs);
                }
            }
        }
        if (transition == Transition::none) {
            continue;
        }
        if (!detail) {
            if (frames.empty()) {
                Detail latest;
                auto& values = latest.ensure<"values">();
                for (const auto& [key, reading] : state.points) {
                    values.insert_or_assign(key, message::telemetry::framePoint(reading));
                }
                detail.emplace(latest);
            } else {
                detail = detailOf(frames);
            }
        }
        batch.add(transition, rule, deviceId, rules.deviceCode, *detail, now, occurredAtMs);
    }
    return next;
}

} // namespace service::alert
