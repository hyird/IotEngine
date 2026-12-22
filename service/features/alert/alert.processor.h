#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/access/access.message.h"
#include "service/common/advisory_lock.h"
#include "service/common/alert/alert.message.h"
#include "service/common/messaging/envelope.h"
#include "service/common/redis_scope.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/worker.h"
#include "service/features/access/access.processor.h"
#include "service/features/alert/alert.entity.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/modules/alert/alert.tables.entity.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/utils/redis.h"

namespace service::alert::metadata {

template <typename Context>
ruvia::task<void> refresh(Context& context);

// KEYS: 设备离线时长哈希、离线截止有序集、离线告警唤醒频道；ARGV[1]: 样本观测时间。
inline constexpr std::string_view kScheduleScript = R"lua(
local values = redis.call('HGETALL', KEYS[1])
if #values == 0 then return 0 end
local earliest = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
local old_earliest = #earliest == 0 and nil or tonumber(earliest[2])
local wake = false
local changed = 0
local observed = tonumber(ARGV[1])
if not observed then return 0 end
for index = 1, #values, 2 do
  local duration = tonumber(values[index + 1])
  if duration then
    local deadline = observed + duration
    local current = redis.call('ZSCORE', KEYS[2], values[index])
    if not current or deadline > tonumber(current) then
      redis.call('ZADD', KEYS[2], deadline, values[index])
      changed = changed + 1
      if not old_earliest or deadline < old_earliest then wake = true end
    end
  end
end
if wake then
  redis.call('PUBLISH', KEYS[3], '1')
end
return changed
)lua";

// 在一个脚本内读取到期成员并将 score 推进到租约截止时间，防止 Worker 失败后丢失离线评估。
inline constexpr std::int64_t kOfflineClaimLeaseMs = 60000;

inline constexpr std::string_view kClaimOfflineScript = R"lua(
local members = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1],
                           'LIMIT', '0', ARGV[2])
for _, member in ipairs(members) do
  redis.call('ZADD', KEYS[1], ARGV[3], member)
end
return members
)lua";

// KEYS: 规则设备集、离线规则标记、就绪标记、离线时长键集合、离线截止有序集、离线告警唤醒频道。
// ARGV: <设备数> <设备 ID...> <离线条目数> 每条 <时长键> <成员> <时长ms> <截止ms> <设备运行态键>。
inline constexpr std::string_view kRefreshScript = R"lua(
local previous = redis.call('SMEMBERS', KEYS[4])
for _, key in ipairs(previous) do redis.call('DEL', key) end
local had_deadlines = redis.call('ZCARD', KEYS[5]) > 0
redis.call('DEL', KEYS[1], KEYS[4], KEYS[5])
local device_count = tonumber(ARGV[1]) or 0
local cursor = 2
for index = 1, device_count do
  redis.call('SADD', KEYS[1], ARGV[cursor])
  cursor = cursor + 1
end
local offline_count = tonumber(ARGV[cursor]) or 0
cursor = cursor + 1
for index = 1, offline_count do
  local duration_key = ARGV[cursor]
  local member = ARGV[cursor + 1]
  local duration = tonumber(ARGV[cursor + 2])
  local deadline = tonumber(ARGV[cursor + 3])
  local runtime_observed = redis.call('HGET', ARGV[cursor + 4], 'last_report_at_ms')
  local runtime_observed_ms = runtime_observed and tonumber(runtime_observed) or nil
  if runtime_observed_ms then
    deadline = math.max(deadline, runtime_observed_ms + duration)
  end
  redis.call('HSET', duration_key, member, duration)
  redis.call('SADD', KEYS[4], duration_key)
  redis.call('ZADD', KEYS[5], deadline, member)
  cursor = cursor + 5
end
redis.call('SET', KEYS[2], offline_count > 0 and '1' or '0')
redis.call('SET', KEYS[3], '1')
if had_deadlines or offline_count > 0 then
  redis.call('PUBLISH', KEYS[6], '1')
end
return offline_count
)lua";

inline constexpr std::string_view kRuleDevicesKey = service::message::alert::kRuleDevicesKey;
inline constexpr std::string_view kOfflineRulesKey = service::message::alert::kOfflineRulesKey;
inline constexpr std::string_view kReadyKey = service::message::alert::kReadyKey;
inline constexpr std::string_view kOfflineDurationKeys = service::message::alert::kOfflineDurationKeys;
inline constexpr std::string_view kOfflineDurationPrefix = service::message::alert::kOfflineDurationPrefix;
inline constexpr std::string_view kOfflineDeadlinesBase = service::message::alert::kOfflineDeadlinesBase;

inline std::string offlineDeadlinesKey() {
    return std::string(kOfflineDeadlinesBase);
}

inline std::string offlineDurationKey(std::string_view deviceId) {
    return std::string(kOfflineDurationPrefix) + std::string(deviceId);
}

template <typename Redis>
ruvia::task<void> schedule(
    const Redis& redis,
    const service::message::RedisChannelScope& scope,
    const std::vector<service::message::ParsedDeviceMessage>& messages
) {
    if (messages.empty()) {
        co_return;
    }
    const auto wakeChannel = service::message::wake::channel(scope, service::message::wake::kFreshnessAlerts);
    static const ruvia::redis_script script(kScheduleScript);
    (void)co_await service::utils::redis::evalShaPipeline(
        redis,
        script,
        "schedule offline alerts",
        messages.size(),
        [&](auto& pipeline, std::string_view sha, std::size_t index) {
            const auto& message = messages[index];
            const auto durationKey = offlineDurationKey(message.deviceId);
            const auto observedAt = std::to_string(message.observedAtMs);
            const std::string_view keys[]{ durationKey, kOfflineDeadlinesBase, wakeChannel };
            const std::string_view args[]{ observedAt };
            pipeline.eval_sha(sha, keys, args);
        }
    );
}

template <typename Redis>
ruvia::task<std::optional<std::int64_t>> nextOfflineDeadline(
    const Redis& redis
) {
    const auto entries = co_await redis.zrange_with_scores(kOfflineDeadlinesBase, 0, 0);
    if (entries.empty()) {
        co_return std::nullopt;
    }
    co_return service::utils::redis::deadlineScore(entries.front().score());
}

template <typename Redis>
ruvia::task<std::vector<std::string>> dueOffline(
    const Redis& redis,
    std::int64_t nowMs,
    std::size_t maximum = 1000
) {
    const auto now = std::to_string(nowMs);
    const auto limit = std::to_string(maximum);
    const auto leaseUntil = std::to_string(nowMs + kOfflineClaimLeaseMs);
    const std::string_view keys[]{ kOfflineDeadlinesBase };
    const std::string_view arguments[]{ now, limit, leaseUntil };
    static const ruvia::redis_script script(kClaimOfflineScript);
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        service::utils::redis::throwValue("read due offline-alert deadlines", reply);
    }
    std::vector<std::string> result;
    result.reserve(reply.array().size());
    for (const auto& value : reply.array()) {
        if (!value.is_string()) {
            service::utils::redis::throwValue("parse due offline-alert deadline", reply);
        }
        result.emplace_back(value.string());
    }
    co_return result;
}

template <typename Redis>
ruvia::task<void> removeOfflineDeadlines(
    const Redis& redis,
    const std::vector<std::string>& members
) {
    if (members.empty()) {
        co_return;
    }
    if (members.size() == 1) {
        (void)co_await redis.zrem(kOfflineDeadlinesBase, members.front());
        co_return;
    }
    // 原生 zrem 仅支持单成员；整批必须一次删除，避免与重新排期交错。
    std::vector<std::string_view> command;
    command.reserve(2 + members.size());
    command.emplace_back("ZREM");
    command.push_back(kOfflineDeadlinesBase);
    command.insert(command.end(), members.begin(), members.end());
    (void)co_await redis.template command<std::int64_t>(command);
}

struct Activity final {
    std::vector<bool> devices;
    bool offlineRules{ false };
};

template <typename Context>
ruvia::task<Activity> activity(
    Context& context,
    const std::vector<service::message::ParsedDeviceMessage>& messages
) {
    if (messages.empty()) {
        co_return Activity{};
    }
    std::map<std::string, std::vector<std::size_t>, std::less<>> positions;
    for (std::size_t index = 0; index < messages.size(); ++index) {
        positions[messages[index].deviceId].push_back(index);
    }
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto pipeline = redis(context).pipeline();
        pipeline.exists(kReadyKey);
        pipeline.get(kOfflineRulesKey);
        for (const auto& [deviceId, indexes] : positions) {
            (void)indexes;
            pipeline.sis_member(kRuleDevicesKey, deviceId);
        }
        // GET 与可变数量的布尔结果混排，保持单次管线读取。
        const auto replies = co_await std::move(pipeline).exec();
        service::utils::redis::requirePipelineSuccess("read alert metadata", replies);
        if (replies.front().integer() == 0) {
            co_await refresh(context);
            continue;
        }
        Activity result;
        result.devices.resize(messages.size(), false);
        result.offlineRules = replies[1].is_string() && replies[1].string() == "1";
        std::size_t replyIndex = 2;
        for (const auto& [deviceId, indexes] : positions) {
            (void)deviceId;
            const bool active = replies[replyIndex].integer() != 0;
            for (const auto index : indexes) {
                result.devices[index] = active;
            }
            ++replyIndex;
        }
        co_return result;
    }
    throw std::runtime_error("alert metadata did not become ready");
}

namespace detail {

template <typename Database>
inline auto refreshQuery(Database&& database) {
    using Type = ruvia::db_data_type;
    ruvia::db_query duration;
    const auto text = ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("condition", "value"), "duration");
    duration.select((ruvia::db_expr::least({ ruvia::db_expr::greatest({ (text).cast(Type::big_int), ruvia::db_expr::value(1) }), ruvia::db_expr::value(86400) })).as("duration_seconds"))
        .and_where(ruvia::pg_expr::regex(text, "^[0-9]{1,10}$"));
    auto queryBuilder = database.template repository<service::alert::entities::AlertRuleEntity>().query_builder("rule");
    const auto deviceId = (service::alert::entities::AlertRuleEntity::column<"device_id">("rule").to_expr()).cast(Type::text);
    const auto ruleId = (service::alert::entities::AlertRuleEntity::column<"id">("rule").to_expr()).cast(Type::text);
    const auto durationSeconds = ruvia::db_expr::case_when({ { ruvia::db_expr::table_column("condition", "value").is_null(), ruvia::db_expr::null() } }, ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("offline_duration", "duration_seconds"), ruvia::db_expr::value(300) }));
    const std::array<ruvia::pg_source_column, 1> sourceColumns1{ { { .name_ = "value" } } };
    ruvia::pg_query_builder(queryBuilder.select({ { "device_id", deviceId }, { "rule_id", ruleId }, { "duration_seconds", durationSeconds }, persistence::AlertInputStateEntity::column<"observed_at_ms">("state").select() })
                                .distinct()
                                .template join<service::device::entities::DeviceEntity>(ruvia::db_join_type::inner, "", service::device::entities::DeviceEntity::column<"id">("device") == service::alert::entities::AlertRuleEntity::column<"device_id">("rule"))
                                .template join_using<persistence::AlertInputStateEntity>(ruvia::db_join_type::left, "state", { persistence::AlertInputStateEntity::column_name<"device_id">() }))
        .join_function(ruvia::pg_join_type::left, ruvia::db_expr::call("jsonb_array_elements", { service::alert::entities::AlertRuleEntity::column<"conditions">("rule").to_expr() }), "condition", ruvia::pg_expr::json_text_equals(ruvia::db_expr::table_column("condition", "value"), "type", "offline"), { .lateral_ = true, .columns_ = sourceColumns1 })
        .join(ruvia::pg_join_type::left, duration, "offline_duration", ruvia::db_expr::value(true).is_true(), { .lateral_ = true })
        .builder()
        .and_where(service::alert::entities::AlertRuleEntity::column<"deleted_at">("rule").is_null())
        .and_where(service::alert::entities::AlertRuleEntity::column<"status">("rule").to_expr() == "enabled")
        .and_where(service::device::entities::DeviceEntity::column<"deleted_at">("device").is_null())
        .and_where(service::device::entities::DeviceEntity::column<"status">("device").to_expr() == "enabled")
        .add_order_by(ruvia::db_expr::column("device_id"))
        .add_order_by(ruvia::db_expr::column("rule_id"))
        .add_order_by(ruvia::db_expr::column("duration_seconds"));
    return queryBuilder;
}

} // namespace detail

template <typename Context>
ruvia::task<void> refresh(Context& context) {
    // Serialize the authoritative snapshot and Redis replacement across instances.
    // Telemetry reads never take this cold-path configuration lock.
    co_await db(context, "background").in_transaction([&context](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAlertMetadataProjection);
        const auto query = detail::refreshQuery(transaction);
        const auto rows = co_await query.template get_many<persistence::RuleMetadata>();

        struct OfflineEntry final {
            std::string durationKey;
            std::string member;
            std::int64_t durationMs{ 0 };
            std::int64_t deadlineMs{ 0 };
            std::string runtimeKey;
        };

        std::set<std::string, std::less<>> devices;
        std::vector<OfflineEntry> offlineEntries;
        const auto now = service::message::utcNowMilliseconds();
        for (const auto& row : rows) {
            const auto& deviceId = row.template get<"device_id">();
            devices.emplace(deviceId);
            if (!row.template has_value<"duration_seconds">() || row.template get<"duration_seconds">() <= 0) {
                continue;
            }
            const auto observedAtMs = row.template has_value<"observed_at_ms">() ? row.template get<"observed_at_ms">() : 0;
            const auto durationMs = row.template get<"duration_seconds">() * 1000;
            offlineEntries.push_back(
                { offlineDurationKey(deviceId),
                  row.template get<"rule_id">() + ":" + std::to_string(durationMs),
                  durationMs,
                  observedAtMs > 0 ? observedAtMs + durationMs : now,
                  service::message::telemetry::runtimeKey(deviceId) }
            );
        }
        std::vector<std::string> arguments;
        arguments.reserve(2 + devices.size() + offlineEntries.size() * 5);
        arguments.push_back(std::to_string(devices.size()));
        for (const auto& deviceId : devices) {
            arguments.push_back(deviceId);
        }
        arguments.push_back(std::to_string(offlineEntries.size()));
        for (const auto& entry : offlineEntries) {
            arguments.push_back(entry.durationKey);
            arguments.push_back(entry.member);
            arguments.push_back(std::to_string(entry.durationMs));
            arguments.push_back(std::to_string(entry.deadlineMs));
            arguments.push_back(entry.runtimeKey);
        }
        const auto& identity = context.template worker_state<std::optional<service::common::WorkerIdentity>>().value();
        const auto wakeChannel = service::message::wake::channel(identity.channels, service::message::wake::kFreshnessAlerts);
        const std::string_view keys[]{ kRuleDevicesKey, kOfflineRulesKey, kReadyKey, kOfflineDurationKeys, kOfflineDeadlinesBase, wakeChannel };
        const std::vector<std::string_view> views(arguments.begin(), arguments.end());
        static const ruvia::redis_script script(kRefreshScript);
        const auto reply = co_await redis(context).eval_script(script, keys, views);
        if (reply.is_error()) {
            service::utils::redis::throwValue("refresh alert metadata", reply);
        }
    });
}

} // namespace service::alert::metadata

namespace service::alert {

class AlertEvaluationService final {
    using Query = ruvia::db_query;
    using Op = ruvia::db_binary_operator;
    using Type = ruvia::db_data_type;

  public:
    // 消费 telemetry 告警复制流的一批条目（Dispatch 已规范化并修复 UTF-8，升级前的副本按需修复）：整批一次元数据读取与规则评估。
    // 失败时整批不确认；重放由 alert_input_state.message_id 与 alert_evaluation_receipt 保证幂等。
    static ruvia::task<void> evaluateTelemetry(ruvia::web_worker_context& context, const std::vector<service::message::StreamMessage>& entries);

    // 记录设备最新告警输入并返回本批样本前值；乱序或重放的样本不覆盖更新的输入。
    static ruvia::task<std::vector<std::string>> recordInputBatch(
        ruvia::web_worker_context& context,
        const std::vector<const service::message::ParsedDeviceMessage*>& values
    );

    static ruvia::task<void> evaluateSamples(
        ruvia::web_worker_context& context,
        const std::vector<const service::message::ParsedDeviceMessage*>& messages,
        const std::vector<std::string>& previousData,
        const std::vector<bool>& active
    );

    static ruvia::task<void>
    evaluateOfflineDue(ruvia::web_worker_context& context);

#ifdef IOT_ENGINE_TESTING
    static std::string evaluationTailForTest();
#endif
    struct Evaluation {
        std::string ruleId;
        std::string ruleName;
        std::string severity;
        std::string deviceId;
        std::string deviceCode;
        bool matched{ false };
        std::int64_t silence;
        std::string recovery;
        std::int64_t recoveryWait;
        std::string data;
        std::string recordId;
        std::string message;
        std::int64_t occurredAtMs{ 0 };
        std::string receiptId;
    };

    static ruvia::task<void>
    applyEvaluations(ruvia::web_worker_context& context, const std::vector<Evaluation>& evaluations);

    static Evaluation evaluation(
        persistence::RuleEvaluation&& row,
        std::string recordId,
        std::int64_t occurredAtMs,
        std::string_view receiptId = {}
    );

    static ruvia::task<void>
    applyBatch(ruvia::web_worker_context& context, const std::vector<Evaluation>& evaluations, std::size_t begin, std::size_t end);

    template <typename Database>
    static ruvia::task<void> publishOutboxRows(
        ruvia::web_worker_context& context,
        Database& database,
        const ruvia::entity_rows<persistence::AlertEventOutboxEntity>& events
    ) {
        if (events.empty()) {
            co_return;
        }
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        (void)co_await service::utils::redis::evalShaPipeline(
            ruvia::redis(context),
            service::messaging::stream::publishEventScript(),
            "publish alert outbox",
            events.size(),
            [&](auto& pipeline, std::string_view scriptSha, std::size_t index) {
                const auto& event = events[index];
                if (!event.has_value<"occurred_at_ms">()) {
                    throw std::runtime_error("invalid alert outbox timestamp");
                }
                service::access::event::queue(
                    pipeline,
                    identity.channels,
                    scriptSha,
                    event.get<"event_id">(),
                    event.get<"event_type">(),
                    event.get<"device_id">(),
                    event.get<"device_code">(),
                    event.get<"occurred_at_ms">(),
                    event.get<"data">()
                );
            }
        );
        std::vector<ruvia::db_tuple> keys;
        keys.reserve(events.size());
        for (const auto& event : events) {
            keys.push_back(ruvia::db_tuple({ ruvia::db_expr::value(event.get<"event_id">()).cast(Type::uuid), ruvia::db_expr::value(event.get<"event_type">()).cast(Type::text) }));
        }
        using Outbox = service::alert::persistence::AlertEventOutboxEntity;
        auto removeBuilder = database.template repository<Outbox>().delete_builder();
        removeBuilder.and_where(ruvia::db_tuple({ Outbox::column<"event_id">().to_expr(), Outbox::column<"event_type">().to_expr() }).in(keys));
        (void)co_await removeBuilder.execute();
    }

    static ruvia::task<void> drainOutbox(ruvia::web_worker_context& context);

    static ruvia::db_query offlineEvaluationQuery(const std::set<std::string, std::less<>>& ruleIds);

    static ruvia::db_query telemetryEvaluationQuery(const std::vector<const service::message::ParsedDeviceMessage*>& messages, const std::vector<std::string_view>& previousData);

    static void activeRules(auto& target) {
        using Rule = service::alert::entities::AlertRuleEntity;
        using Device = service::device::entities::DeviceEntity;
        target.and_where(Rule::column<"deleted_at">("rule").is_null())
            .and_where(Rule::column<"status">("rule") == "enabled")
            .and_where(Device::column<"deleted_at">("device").is_null())
            .and_where(Device::column<"status">("device") == "enabled");
    }

    static ruvia::db_expr conditionText(std::string_view key);

    static ruvia::db_expr sampleValue(std::string_view column);

    static void appendEvaluation(Query& query);
};

} // namespace service::alert
