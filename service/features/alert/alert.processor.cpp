#include "service/features/alert/alert.processor.h"

#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>
#include <utility>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/decimal_text.h>

#include "service/common/database/expression.h"
#include "service/common/messaging/envelope.h"
#include "service/features/alert/alert.entity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/alert/rule/rule.service.h"
#include "service/modules/device/device.tables.entity.h"

namespace service::alert {
namespace {

using RuleRow = entities::AlertRuleEntity;
using Record = entities::AlertRecordEntity;
using Device = device::entities::DeviceEntity;
using Deadline = persistence::AlertDeadlineEntity;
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
RUVIA_MODEL(AlertSummary, RUVIA_REQUIRED_FIELD(id, ruvia::uuid), RUVIA_REQUIRED_FIELD(ruleId, ruvia::uuid), RUVIA_REQUIRED_FIELD(ruleName, ruvia::model_string), RUVIA_REQUIRED_FIELD(severity, ruvia::model_string), RUVIA_REQUIRED_FIELD(status, ruvia::model_string));
RUVIA_MODEL(EventData, RUVIA_REQUIRED_FIELD(alert, AlertSummary), RUVIA_REQUIRED_FIELD(values, ruvia::json_value));
RUVIA_MODEL(EventPayload, RUVIA_REQUIRED_FIELD(device_code, ruvia::model_string), RUVIA_REQUIRED_FIELD(data, EventData));

ruvia::json_value detailOf(std::span<const telemetry::FramePtr> frames) {
    Detail detail;
    auto& values = detail.ensure<"values">();
    for (const auto& frame : frames) {
        for (std::uint32_t ordinal = 0; ordinal < frame->size(); ++ordinal) {
            const telemetry::Reading reading{ frame, ordinal };
            values.insert_or_assign(reading.point().get<"id">().view(), message::telemetry::framePoint(reading));
        }
    }
    return ruvia::json_value(detail);
}

void selectDefinitions(auto& query) {
    query.select({ { "id", RuleRow::column<"id">("r").to_expr().cast(Type::text) }, { "device_id", RuleRow::column<"device_id">("r").to_expr().cast(Type::text) }, { "device_code", Expr::coalesce({ ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("d").to_expr(), "device_code"), sql::text("") }) }, { "version", RuleRow::column<"updated_at">("r").to_expr().cast(Type::text) }, RuleRow::column<"name">("r").select(), RuleRow::column<"severity">("r").select(), { "conditions", RuleRow::column<"conditions">("r").to_expr().cast(Type::text) }, RuleRow::column<"logic">("r").select(), RuleRow::column<"silence_duration">("r").select(), RuleRow::column<"recovery_condition">("r").select(), RuleRow::column<"recovery_wait_seconds">("r").select() })
        .template join<Device>(ruvia::db_join_type::inner, "d", Device::column<"id">("d") == RuleRow::column<"device_id">("r"))
        .and_where(RuleRow::column<"deleted_at">("r").is_null())
        .and_where(RuleRow::column<"status">("r") == "enabled")
        .and_where(Device::column<"deleted_at">("d").is_null())
        .and_where(Device::column<"status">("d") == "enabled");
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

// 未恢复的记录必然是该规则最近一条，按规则聚合即可得到触发进度。
ruvia::task<void> loadProgress(ruvia::db_executor database, const std::vector<std::string_view>& ruleIds, std::unordered_map<std::string, Progress>& progress) {
    for (const auto id : ruleIds) {
        progress.try_emplace(std::string(id));
    }
    auto query = database.repository<Record>().query_builder();
    const auto triggered = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, Expr::max(Record::column<"triggered_at">().to_expr())) * 1000;
    query.select({ { "rule_id", Record::column<"rule_id">().to_expr().cast(Type::text) }, { "triggered", triggered.cast(Type::big_int) }, { "open", ruvia::pg_expr::bool_or(Record::column<"status">().in({ "active", "acknowledged" })) } })
        .where(Record::column<"rule_id">().in(ruleIds))
        .add_group_by({ Record::column<"rule_id">().to_expr() });
    for (const auto& row : co_await query.get_many<persistence::RuleProgress>()) {
        progress.at(row.get<"rule_id">()) = { .open = row.get<"open">(), .triggeredAt = row.get<"triggered">(), .clearedAt = {} };
    }
}

Query incoming(const ruvia::model_array<persistence::TransitionRow>& rows) {
    const ruvia::pg_source_column columns[]{ { "id", { Type::uuid } }, { "event_id", { Type::uuid } }, { "rule_id", { Type::uuid } }, { "device_id", { Type::uuid } }, { "version", { Type::text } }, { "severity", { Type::text } }, { "message", { Type::text } }, { "detail", { Type::jsonb } }, { "payload", { Type::jsonb } }, { "at", { Type::big_int } }, { "occurred", { Type::big_int } } };
    ruvia::pg_query query;
    query.select(Expr::star("batch")).from_function(telemetry::persistence::records(rows), "batch", { .columns_ = columns });
    return std::move(query).take_query();
}

Expr field(std::string_view name) {
    return Expr::table_column("i", name);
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
        if (token.front() == '"') {
            result.emplace(key, scalarText(ruvia::json_value::parse(token).value()));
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
    EventPayload payload;
    payload.set<"device_code">(deviceCode);
    auto& data = payload.ensure<"data">();
    data.ensure<"alert">().set<"id">(id).set<"ruleId">(ruvia::uuid{ rule.id }).set<"ruleName">(rule.name).set<"severity">(rule.severity).set<"status">(status);
    data.set<"values">(detail.clone());
    const auto position = transitions_[rule.id]++;
    if (position == waves_.size()) {
        waves_.emplace_back();
    }
    auto& wave = waves_[position];
    auto& row = (triggered ? wave.triggered : wave.resolved).emplace_back();
    row.set<"id">(id).set<"event_id">(ruvia::uuid{ infra::nextUuidV7(uuids_) }).set<"rule_id">(ruvia::uuid{ rule.id }).set<"device_id">(ruvia::uuid{ deviceId }).set<"version">(rule.version).set<"severity">(rule.severity).set<"message">(rule.name + " 触发告警").set<"detail">(detail.clone()).set<"payload">(ruvia::json_value(payload)).set<"at">(nowMs).set<"occurred">(occurredAtMs);
}

void AlertBatch::appendEvents(ruvia::db_pipeline& pipeline, Events& events, bool returnRecordIds) {
    if (!returnRecordIds) {
        pipeline.execute(events.query());
        return;
    }
    // 只返回实际写入的告警 ID。恢复用原记录的 ID，不能用本批生成的事件 ID。
    const auto data = ruvia::pg_expr::json_get(Outbox::column<"payload">().to_expr(), "data");
    events.returning({ { "record_id", ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(data, "alert"), "id") } });
    pipeline.query(events.query());
}

// 锁住实际求值的规则版本：并发删除会等到本事务提交后再恢复记录，不会留下无人恢复的告警。
void AlertBatch::trigger(Events& events, Records& records, const Rows& rows) {
    Query current;
    current.select(Expr::star("i"))
        .from(incoming(rows), "i")
        .join(ruvia::db_join_type::inner, RuleRow::table_name(), "r", RuleRow::column<"id">("r").to_expr() == field("rule_id"))
        .join(ruvia::db_join_type::inner, Device::table_name(), "d", Device::column<"id">("d") == RuleRow::column<"device_id">("r"))
        .and_where(RuleRow::column<"updated_at">("r").to_expr().cast(Type::text) == field("version"))
        .and_where(RuleRow::column<"deleted_at">("r").is_null())
        .and_where(RuleRow::column<"status">("r") == "enabled")
        .and_where(Device::column<"deleted_at">("d").is_null())
        .and_where(Device::column<"status">("d") == "enabled")
        .add_order_by(field("rule_id"))
        .lock({ .mode_ = ruvia::db_row_lock::share });
    Query created;
    created.select({ field("id"), field("rule_id"), field("device_id"), field("severity"), sql::text("active"), field("message"), field("detail"), telemetry::persistence::timestamp(field("at")) }).from("incoming", "i");
    records.insert_from({ "id", "rule_id", "device_id", "severity", "status", "message", "detail", "triggered_at" }, created).on_conflict({ .do_nothing_ = true }).returning({ Record::column<"id">().select() });
    Query outbox;
    outbox.select({ field("event_id"), sql::text("device.alert.triggered"), sql::text("alert"), field("device_id").cast(Type::text), sql::text("active"), sql::integer(1), field("payload"), telemetry::persistence::timestamp(field("occurred")) })
        .from("created")
        .join(ruvia::db_join_type::inner, "incoming", "i", field("id") == Expr::table_column("created", "id"));
    events.with("incoming", current).with("created", records).insert_from({ "id", "event_type", "aggregate_type", "aggregate_id", "action", "schema_version", "payload", "occurred_at" }, outbox);
}

// 按规则恢复而不是按记录 ID：未恢复的记录可能由离线复核在别处创建。
void AlertBatch::resolve(Events& events, Records& records, const Rows& rows) {
    records.set(Record::column<"status">().set("resolved")).set(Record::column<"resolved_at">().set_now()).set(Record::column<"updated_at">().set_now());
    ruvia::pg_write_query_builder(records).update_from_cte("incoming", "i").builder().where(Record::column<"rule_id">("record").to_expr() == field("rule_id")).and_where(Record::column<"status">("record").in({ "active", "acknowledged" })).returning({ Record::column<"id">("record").select(), { "event_id", field("event_id") } });
    Query outbox;
    const auto id = Expr::call("to_jsonb", { Expr::table_column("resolved", "id") });
    outbox.select({ field("event_id"), sql::text("device.alert.resolved"), sql::text("alert"), field("device_id").cast(Type::text), sql::text("resolved"), sql::integer(1), ruvia::pg_expr::jsonb_set(field("payload"), { "data", "alert", "id" }, id), telemetry::persistence::timestamp(field("occurred")) })
        .from("resolved")
        .join(ruvia::db_join_type::inner, "incoming", "i", field("event_id") == Expr::table_column("resolved", "event_id"));
    events.with("incoming", incoming(rows)).with("resolved", records).insert_from({ "id", "event_type", "aggregate_type", "aggregate_id", "action", "schema_version", "payload", "occurred_at" }, outbox);
}

ruvia::task<void> AlertEngine::load(ruvia::db_executor database) {
    if (!stale_) {
        co_return;
    }
    // 先清标记再查询，查询期间到达的变更留给下一批。
    stale_ = false;
    RuleIndex rules;
    try {
        auto query = database.repository<RuleRow>().query_builder("r");
        selectDefinitions(query);
        for (const auto& row : co_await query.get_many<persistence::RuleDefinition>()) {
            auto& device = rules[row.get<"device_id">()];
            const auto& rule = device.entries.emplace_back(compile(row));
            device.deviceCode = row.get<"device_code">();
            for (const auto key : rule.conditions.keys()) {
                if (std::ranges::find(device.keys, key) == device.keys.end()) {
                    device.keys.emplace_back(key);
                }
            }
            device.previous |= rule.conditions.needsPrevious();
            for (const auto duration : rule.conditions.durations()) {
                device.shortestOfflineMs = device.offline ? (std::min)(device.shortestOfflineMs, duration) : duration;
                device.offline = true;
            }
        }
    } catch (...) {
        stale_ = true;
        throw;
    }
    // 只有内容未变的规则保留触发进度。
    std::unordered_map<std::string, Progress> kept;
    for (const auto& [id, device] : rules) {
        const auto previous = rules_.find(id);
        if (previous == rules_.end()) {
            continue;
        }
        for (const auto& rule : device.entries) {
            const auto same = std::ranges::find(previous->second.entries, rule.id, &Rule::id);
            if (same != previous->second.entries.end() && same->version == rule.version) {
                if (auto progress = progress_.extract(rule.id)) {
                    kept.insert(std::move(progress));
                }
            }
        }
    }
    progress_ = std::move(kept);
    rules_ = std::move(rules);
}

const DeviceRules* AlertEngine::find(std::string_view deviceId) const {
    const auto found = rules_.find(deviceId);
    return found == rules_.end() ? nullptr : &found->second;
}

void AlertEngine::forget(std::string_view deviceId) {
    if (const auto* rules = find(deviceId)) {
        for (const auto& rule : rules->entries) {
            progress_.erase(rule.id);
        }
    }
}

ruvia::task<void> AlertEngine::prepare(ruvia::db_executor database, std::span<const std::string_view> deviceIds) {
    std::vector<std::string_view> missing;
    for (const auto id : deviceIds) {
        if (const auto* rules = find(id)) {
            for (const auto& rule : rules->entries) {
                if (!progress_.contains(rule.id)) {
                    missing.push_back(rule.id);
                }
            }
        }
    }
    if (!missing.empty()) {
        co_await loadProgress(database, missing, progress_);
    }
}

void AlertEngine::evaluate(const DeviceRules& rules, std::string_view deviceId, const PointValues& previous, const PointValues& current, std::int64_t activityAtMs, std::int64_t occurredAtMs, std::span<const telemetry::FramePtr> frames, AlertBatch& batch) {
    const auto now = message::utcNowMilliseconds();
    std::optional<ruvia::json_value> detail;
    for (const auto& rule : rules.entries) {
        if (frames.empty() && !rule.conditions.usesOffline()) {
            continue;
        }
        const auto result = rule.conditions.evaluate(current, previous, activityAtMs, now);
        const auto transition = rule.advance(progress_.at(rule.id), result.matched, now);
        if (transition == Transition::none) {
            continue;
        }
        if (!detail) {
            detail = detailOf(frames);
        }
        batch.add(transition, rule, deviceId, rules.deviceCode, *detail, now, occurredAtMs);
    }
}

ruvia::task<std::optional<std::int64_t>> OfflineMonitor::nextDeadline(ruvia::web_worker_context& context) {
    auto query = ruvia::db(context).repository<Deadline>().query_builder();
    query.select({ Deadline::column<"due_at_ms">().select() }).order_by(Deadline::column<"due_at_ms">().asc()).limit(1);
    co_return co_await query.get_scalar<std::int64_t>();
}

namespace {

// 复核期间规则可能被改动并重新置为立即复核，只推进读到的那次截止时间。
void postpone(ruvia::db_write_query_builder<Deadline>& update, const ruvia::db_values_builder& next) {
    update.with("next", next).set(Deadline::column<"due_at_ms">().set(Expr::table_column("n", "due")));
    ruvia::pg_write_query_builder(update).update_from_cte("next", "n").builder().where(Deadline::column<"rule_id">("s").to_expr() == Expr::table_column("n", "rule_id")).and_where(Deadline::column<"due_at_ms">("s").to_expr() == Expr::table_column("n", "expected"));
}

} // namespace

ruvia::task<void> OfflineMonitor::evaluateDue(ruvia::web_worker_context& context) {
    const auto database = ruvia::db(context);
    const auto now = message::utcNowMilliseconds();
    const auto due = Deadline::column<"due_at_ms">();
    auto pending = database.repository<Deadline>().query_builder();
    pending.where(due.to_expr() <= now).order_by(due.asc()).limit(256);
    const auto deadlines = co_await pending.get_many();
    if (deadlines.empty()) {
        co_return;
    }
    std::vector<std::string_view> ruleIds;
    ruleIds.reserve(deadlines.size());
    std::map<std::string_view, std::int64_t> expected;
    for (const auto& row : deadlines) {
        ruleIds.push_back(row.get<"rule_id">());
        expected.emplace(ruleIds.back(), row.get<"due_at_ms">());
    }
    auto query = database.repository<RuleRow>().query_builder("r");
    selectDefinitions(query);
    query.and_where(RuleRow::column<"id">("r").in(ruleIds));
    const auto definitions = co_await query.get_many<persistence::RuleDefinition>();
    std::vector<std::string_view> deviceIds;
    for (const auto& row : definitions) {
        if (std::ranges::find(deviceIds, std::string_view(row.get<"device_id">())) == deviceIds.end()) {
            deviceIds.push_back(row.get<"device_id">());
        }
    }
    telemetry::DeviceStates states;
    std::unordered_map<std::string, Progress> progress;
    if (!definitions.empty()) {
        // 库中状态随每次提交可完整恢复，活动时间不会落后于已提交的上报。
        states = co_await telemetry::loadStates(database, context.worker_state<telemetry::LayoutCache>(), deviceIds, telemetry::Restore::View);
        co_await loadProgress(database, ruleIds, progress);
    }
    const std::array<std::string_view, 3> columns{ "rule_id", "expected", "due" };
    ruvia::db_values_builder next(columns);
    AlertBatch batch(context.worker_state<common::UuidV7State>());
    for (const auto& row : definitions) {
        const auto rule = compile(row);
        const auto& deviceId = row.get<"device_id">();
        const auto found = states.find(deviceId);
        const telemetry::DeviceState empty;
        const auto& state = found == states.end() ? empty : found->second;
        DeviceRules references;
        for (const auto key : rule.conditions.keys()) {
            references.keys.emplace_back(key);
        }
        const auto result = rule.conditions.evaluate(pointValues(references, state.points), {}, state.reported, now);
        // 设备恢复上报时由归属 Worker 恢复告警；这里只兜底两边交错时遗留的记录。
        auto& current = progress.at(rule.id);
        current.clearedAt = current.triggeredAt;
        if (const auto transition = rule.advance(current, result.matched, now); transition != Transition::none) {
            std::vector<telemetry::FramePtr> frames;
            for (const auto& [id, reading] : state.points) {
                if (std::ranges::find(frames, reading.frame) == frames.end()) {
                    frames.push_back(reading.frame);
                }
            }
            batch.add(transition, rule, deviceId, row.get<"device_code">(), detailOf(frames), now, now);
        }
        // 已离线时按规则时长继续复核：期间恢复上报再离线，也能在下一次复核时按新的活动时间改期。
        const auto& durations = rule.conditions.durations();
        const auto later = durations.empty() ? now : now + *std::ranges::max_element(durations);
        next.row({ sql::uuid(rule.id), Expr::value(expected.at(rule.id)).cast(Type::big_int), Expr::value(result.nextOfflineAtMs ? result.nextOfflineAtMs : later).cast(Type::big_int) });
    }
    co_await database.in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto pipeline = transaction.pipeline();
        batch.append(transaction, pipeline, false);
        if (!definitions.empty()) {
            auto update = transaction.repository<Deadline>().update_builder("s");
            postpone(update, next);
            pipeline.execute(update.query());
        }
        // 规则或设备已停用，不再复核；重新启用时触发器会重建。
        std::vector<std::string_view> inactive;
        for (const auto id : ruleIds) {
            if (std::ranges::none_of(definitions, [id](const auto& row) {
                    return row.template get<"id">() == id;
                })) {
                inactive.push_back(id);
            }
        }
        if (!inactive.empty()) {
            auto remove = transaction.repository<Deadline>().delete_builder();
            remove.where(Deadline::column<"rule_id">().in(inactive));
            pipeline.execute(remove.query());
        }
        (void)co_await pipeline.flush();
    });
}

} // namespace service::alert
