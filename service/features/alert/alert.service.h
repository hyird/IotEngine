#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/http.h"
#include "service/common/message_access.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/redis_scope.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/features/access/access.entity.h"
#include "service/features/access/access.service.h"
#include "service/features/alert/alert.entity.h"
#include "service/features/configuration/configuration.entity.h"
#include "service/features/configuration/configuration.service.h"
#include "service/features/live/live.service.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/telemetry/telemetry.protocol.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::alert::metadata {

template <typename Context>
ruvia::task<void> refresh(Context& context);

// KEYS: 设备离线时长哈希、离线截止有序集、共享唤醒流、消费输入通知频道；ARGV[1]: 样本观测时间。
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
  local entry_id = redis.call('XADD', KEYS[3], 'MAXLEN', '~', '100000', '*', 'task', 'freshness-alerts')
  redis.call('PUBLISH', KEYS[4], entry_id)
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

// KEYS: 规则设备集、离线规则标记、就绪标记、离线时长键集合、离线截止有序集、共享唤醒流、消费输入通知频道。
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
  local entry_id = redis.call('XADD', KEYS[6], 'MAXLEN', '~', '100000', '*',
                              'task', 'freshness-alerts')
  redis.call('PUBLISH', KEYS[7], entry_id)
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
    const std::vector<service::message::ParsedDeviceMessage>& messages,
    std::string_view instance
) {
    if (messages.empty()) {
        co_return;
    }
    const auto deadlinesKey = offlineDeadlinesKey();
    const auto wakeStream = service::message::workerWakeStream(std::nullopt, instance);
    const auto wakeChannel = service::message::consumer::inputChannel(scope, wakeStream);
    thread_local std::string scheduleSha1;
    (void)co_await service::utils::redis::evalShaPipeline(
        redis,
        scheduleSha1,
        kScheduleScript,
        "schedule offline alerts",
        [&](auto& pipeline, std::string_view sha) {
            for (const auto& message : messages) {
                const auto durationKey = offlineDurationKey(message.deviceId);
                const auto observedAt = std::to_string(message.observedAtMs);
                const std::string_view keys[]{ durationKey, deadlinesKey, wakeStream, wakeChannel };
                const std::string_view args[]{ observedAt };
                pipeline.eval_sha(sha, keys, args);
            }
        }
    );
}

template <typename Redis>
ruvia::task<std::optional<std::int64_t>> nextOfflineDeadline(
    const Redis& redis
) {
    const auto reply = co_await redis.command("ZRANGE", offlineDeadlinesKey(), "0", "0", "WITHSCORES");
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        service::utils::redis::throwValue("read next offline-alert deadline", reply);
    }
    if (reply.array().empty()) {
        co_return std::nullopt;
    }
    if (reply.array().size() != 2 ||
        !reply.array()[1].is_string()) {
        service::utils::redis::throwValue("parse next offline-alert deadline", reply);
    }
    const auto score = service::utils::parseInt64(
        std::optional<std::string_view>{ reply.array()[1].string() }
    );
    if (!score) {
        throw std::runtime_error("invalid offline-alert deadline score");
    }
    co_return *score;
}

template <typename Redis>
ruvia::task<std::vector<std::string>> dueOffline(
    const Redis& redis,
    std::int64_t nowMs,
    std::size_t maximum = 1000
) {
    const auto key = offlineDeadlinesKey();
    const auto now = std::to_string(nowMs);
    const auto limit = std::to_string(maximum);
    const auto leaseUntil = std::to_string(nowMs + kOfflineClaimLeaseMs);
    const std::string_view keys[]{ key };
    const std::string_view arguments[]{ now, limit, leaseUntil };
    const auto reply = co_await redis.eval(kClaimOfflineScript, keys, arguments);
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
    const auto key = offlineDeadlinesKey();
    std::vector<std::string_view> command;
    command.reserve(2 + members.size());
    command.push_back("ZREM");
    command.push_back(key);
    for (const auto& member : members) {
        command.push_back(member);
    }
    (void)co_await redis.command(command);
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
        pipeline.command("GET", kOfflineRulesKey);
        for (const auto& [deviceId, indexes] : positions) {
            (void)indexes;
            pipeline.command("SISMEMBER", kRuleDevicesKey, deviceId);
        }
        const auto replies = co_await std::move(pipeline).exec();
        service::utils::redis::requirePipelineSuccess("read alert metadata", replies);
        const bool ready = !replies.empty() &&
            replies.front().kind() == ruvia::redis_value::kind_type::integer &&
            replies.front().integer() != 0;
        if (!ready) {
            co_await refresh(context);
            continue;
        }
        Activity result;
        result.devices.resize(messages.size(), false);
        result.offlineRules = replies.size() > 1 &&
            replies[1].is_string() &&
            replies[1].string() == "1";
        std::size_t replyIndex = 2;
        for (const auto& [deviceId, indexes] : positions) {
            (void)deviceId;
            const bool active = replyIndex < replies.size() &&
                replies[replyIndex].kind() == ruvia::redis_value::kind_type::integer &&
                replies[replyIndex].integer() != 0;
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
    auto queryBuilder = database.template repository<service::alert::persistence::AlertRuleEntity>().query_builder("rule");
    const auto deviceId = (ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"device_id">().name())).cast(Type::text);
    const auto ruleId = (ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"id">().name())).cast(Type::text);
    const auto durationSeconds = ruvia::db_expr::case_when({ { ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::table_column("condition", "value")), ruvia::db_expr::null() } }, ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("offline_duration", "duration_seconds"), ruvia::db_expr::value(300) }));
    const std::array<ruvia::pg_source_column, 1> sourceColumns1{ { { .name_ = "value" } } };
    ruvia::pg_query_builder(queryBuilder.select({ { "value0", deviceId }, { "value1", ruleId }, { "value2", durationSeconds }, { "observed_at_ms", ruvia::db_expr::table_column("state", service::alert::persistence::AlertInputStateEntity::column<"observed_at_ms">().name()) }, { "id", (ruvia::db_expr::table_column("device", service::configuration::persistence::DeviceEntity::column<"id">().name())).cast(Type::text) } }).distinct().template join<service::configuration::persistence::DeviceEntity>(ruvia::db_join_type::inner, "", ruvia::db_expr::table_column("device", service::configuration::persistence::DeviceEntity::column<"id">().name()) == ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"device_id">().name())).template join<service::alert::persistence::AlertInputStateEntity>(ruvia::db_join_type::left, "state", ruvia::db_expr::table_column("state", service::alert::persistence::AlertInputStateEntity::column<"device_id">().name()) == ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"device_id">().name()))).join_function(ruvia::pg_join_type::left, ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"conditions">().name()) }), "condition", ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("condition", "value"), "type") == ruvia::db_expr::value("offline"), { .lateral_ = true, .columns_ = sourceColumns1 }).join(ruvia::pg_join_type::left, duration, "offline_duration", ruvia::db_expr::value(true).is_true(), { .lateral_ = true }).builder().and_where(ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"deleted_at">().name()).is_null()).and_where(ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"status">().name()) == ruvia::db_expr::value("enabled")).and_where(ruvia::db_expr::table_column("device", service::configuration::persistence::DeviceEntity::column<"deleted_at">().name()).is_null()).and_where(ruvia::db_expr::table_column("device", service::configuration::persistence::DeviceEntity::column<"status">().name()) == ruvia::db_expr::value("enabled")).add_order_by(ruvia::db_expr::column("value0")).add_order_by(ruvia::db_expr::column("value1")).add_order_by(ruvia::db_expr::column("value2"));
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
        const auto rows = co_await query.get_raw_many();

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
            const std::string deviceId(row[0].template as<std::string_view>().value_or(std::string_view{}));
            devices.emplace(deviceId);
            const auto durationSeconds = row[2].template as<std::int64_t>();
            if (!durationSeconds || *durationSeconds <= 0) {
                continue;
            }
            const auto observedAtMs = row[3].template as<std::int64_t>().value_or(0);
            const auto durationMs = *durationSeconds * 1000;
            offlineEntries.push_back(
                { offlineDurationKey(deviceId),
                  row[1].template as<std::string>().value_or(std::string{}) + ":" + std::to_string(durationMs),
                  durationMs,
                  observedAtMs > 0 ? observedAtMs + durationMs : now,
                  service::message::telemetry::runtimeKey(row[4].template as<std::string_view>().value_or(std::string_view{})) }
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
        std::vector<std::string> keys{
            std::string(kRuleDevicesKey),
            std::string(kOfflineRulesKey),
            std::string(kReadyKey),
            std::string(kOfflineDurationKeys),
            offlineDeadlinesKey(),
            service::message::workerWakeStream(std::nullopt, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId)
        };
        keys.push_back(service::message::consumer::inputChannel(context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, keys.back()));
        std::vector<std::string_view> keyViews(keys.begin(), keys.end());
        std::vector<std::string_view> views;
        views.reserve(arguments.size());
        for (const auto& argument : arguments) {
            views.push_back(argument);
        }
        const auto reply = co_await redis(context).eval(kRefreshScript, keyViews, views);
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
    static ruvia::task<void> evaluateTelemetry(ruvia::web_worker_context& context, const std::vector<service::message::StreamMessage>& entries) {
        if (entries.empty()) {
            co_return;
        }
        std::vector<service::message::ParsedDeviceMessage> messages;
        messages.reserve(entries.size());
        for (const auto& entry : entries) {
            messages.push_back(service::message::parsedFrom(entry));
            service::telemetry::contract::repairInvalidUtf8(messages.back());
        }
        co_await service::configuration::fenceAcquisition(context, messages, [&context, &messages]() -> ruvia::task<void> {
            std::erase_if(messages, [](const auto& value) {
                return value.historyOnly;
            });
            const auto metadataState = co_await metadata::activity(context, messages);
            if (metadataState.offlineRules) {
                co_await metadata::schedule(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, messages, context.worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId);
            }
            auto active = metadataState.devices;
            std::vector<std::size_t> pendingNonEmpty;
            pendingNonEmpty.reserve(messages.size());
            for (std::size_t index = 0; index < messages.size(); ++index) {
                if (service::telemetry::contract::isSl651EmptyReport(messages[index])) {
                    active[index] = false;
                } else {
                    pendingNonEmpty.push_back(index);
                }
            }
            // 按设备分波批处理：每波内设备互不重复，避免 ON CONFLICT DO UPDATE 同批命中同一行并合并评估与写库。
            std::vector<std::size_t> cursorWave;
            std::vector<std::size_t> nextWave;
            cursorWave = std::move(pendingNonEmpty);
            while (!cursorWave.empty()) {
                std::vector<const service::message::ParsedDeviceMessage*> waveMessages;
                std::vector<bool> waveActive;
                std::unordered_set<std::string_view> seenDevices;
                nextWave.clear();
                for (const auto index : cursorWave) {
                    if (seenDevices.insert(messages[index].deviceId).second) {
                        waveMessages.push_back(&messages[index]);
                        waveActive.push_back(index < active.size() && active[index]);
                    } else {
                        nextWave.push_back(index);
                    }
                }
                const auto wavePrevious = co_await recordInputBatch(context, waveMessages);
                co_await evaluateSamples(context, waveMessages, wavePrevious, waveActive);
                cursorWave.swap(nextWave);
            }
        });
    }

    // 记录设备最新告警输入并返回本批样本前值；乱序或重放的样本不覆盖更新的输入。
    static ruvia::task<std::vector<std::string>> recordInputBatch(
        ruvia::web_worker_context& context,
        const std::vector<const service::message::ParsedDeviceMessage*>& values
    ) {
        using State = persistence::AlertInputStateEntity;
        std::vector<std::string> previous(values.size(), "{}");
        if (values.empty()) {
            co_return previous;
        }
        const auto newer = ruvia::db_expr::binary(ruvia::db_tuple({ ruvia::db_expr::excluded(State::column<"observed_at_ms">().name()), ruvia::db_expr::excluded(State::column<"message_id">().name()) }), Op::greater, ruvia::db_tuple({ State::column<"observed_at_ms">().to_expr(), State::column<"message_id">().to_expr() }));
        const std::array<std::string_view, 5> stateColumns{ State::column<"device_id">().name(), State::column<"observed_at_ms">().name(), State::column<"message_id">().name(), State::column<"data">().name(), State::column<"previous_data">().name() };
        auto stateBuilder = ruvia::db(context, "background").template repository<State>().insert_builder();
        ruvia::db_values_builder stateValues(stateColumns);
        for (const auto* value : values) {
            stateValues.row({ (ruvia::db_expr::value(value->deviceId)).cast(Type::uuid), (ruvia::db_expr::value(value->observedAtMs)).cast(Type::big_int), (ruvia::db_expr::value(value->messageId)).cast(Type::uuid), (ruvia::db_expr::value(value->valuesJson)).cast(Type::jsonb), (ruvia::db_expr::value("{}")).cast(Type::jsonb) });
        }

        const std::array<ruvia::borrowed_text, 1> conflictColumns2{ { State::column<"device_id">().name() } };

        const std::array<ruvia::db_assignment, 4> conflictUpdates4{ { { State::column<"previous_data">().name(), ruvia::db_expr::case_when({ { newer, State::column<"data">().to_expr() } }, State::column<"previous_data">().to_expr()) }, { State::column<"data">().name(), ruvia::db_expr::case_when({ { newer, ruvia::db_expr::excluded(State::column<"data">().name()) } }, State::column<"data">().to_expr()) }, { State::column<"observed_at_ms">().name(), ruvia::db_expr::greatest({ ruvia::db_expr::excluded(State::column<"observed_at_ms">().name()), State::column<"observed_at_ms">().to_expr() }) }, { State::column<"message_id">().name(), ruvia::db_expr::case_when({ { newer, ruvia::db_expr::excluded(State::column<"message_id">().name()) } }, State::column<"message_id">().to_expr()) } } };
        stateBuilder
            .insert_from(stateColumns, stateValues.query())
            .on_conflict({ .conflict_target_ = conflictColumns2, .update_set_ = conflictUpdates4 })
            .returning({
                { "device_id", (ruvia::db_expr::column(State::column<"device_id">().name())).cast(Type::text) },
                { "message_id", (ruvia::db_expr::column(State::column<"message_id">().name())).cast(Type::text) },
                { "previous_data", (ruvia::db_expr::column(State::column<"previous_data">().name())).cast(Type::text) },
            });
        const auto rows = co_await stateBuilder.get_raw_many();
        if (rows.empty()) {
            co_return previous;
        }
        std::unordered_map<std::string_view, std::size_t> byDevice;
        byDevice.reserve(values.size());
        for (std::size_t index = 0; index < values.size(); ++index) {
            byDevice.emplace(values[index]->deviceId, index);
        }
        for (const auto& row : rows) {
            const auto deviceId = row[0].template as<std::string_view>().value_or(std::string_view{});
            const auto it = byDevice.find(deviceId);
            if (it == byDevice.end()) {
                continue;
            }
            const auto storedMessageId = row[1].template as<std::string_view>().value_or(std::string_view{});
            if (storedMessageId == values[it->second]->messageId) {
                previous[it->second] = std::string(row[2].template as<std::string_view>().value_or("{}"));
            }
        }
        co_return previous;
    }

    static ruvia::task<void> evaluateSamples(
        ruvia::web_worker_context& context,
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
            if (index < active.size() && active[index]) {
                relevant.push_back(messages[index]);
                relevantPrevious.push_back(previousData[index]);
            }
        }
        if (relevant.empty()) {
            co_return;
        }

        const auto evaluationPlan = telemetryEvaluationQuery(relevant, relevantPrevious);
        auto evaluationBuilder = ruvia::db(context, "background").template repository<service::alert::persistence::AlertRuleEntity>().query_builder("evaluation");
        evaluationBuilder.with("evaluation", evaluationPlan).from_cte("evaluation").select({ ruvia::db_selection::star("evaluation") });
        const auto rules = co_await evaluationBuilder.get_raw_many();
        if (rules.empty()) {
            co_await drainOutbox(context);
            co_return;
        }
        std::vector<Evaluation> allEvaluations;
        allEvaluations.reserve(rules.size());
        for (const auto& row : rules) {
            const auto parsedSequence = row[0].template as<std::int64_t>();
            if (!parsedSequence || *parsedSequence < 0) {
                continue;
            }
            const auto sequence = static_cast<std::size_t>(*parsedSequence);
            if (sequence >= relevant.size()) {
                continue;
            }
            allEvaluations.push_back(
                evaluation(
                    row,
                    1,
                    relevant[sequence]->valuesJson,
                    service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()),
                    relevant[sequence]->observedAtMs,
                    relevant[sequence]->messageId
                )
            );
        }
        co_await applyEvaluations(context, allEvaluations);
        co_await drainOutbox(context);
    }

    static ruvia::task<void>
    evaluateOfflineDue(ruvia::web_worker_context& context) {
        const auto now = nowMilliseconds();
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
            auto evaluationBuilder = ruvia::db(context, "background").template repository<service::alert::persistence::AlertRuleEntity>().query_builder("evaluation");
            evaluationBuilder.with("evaluation", evaluationPlan).from_cte("evaluation").select({ ruvia::db_selection::star("evaluation") });
            const auto rules = co_await evaluationBuilder.get_raw_many();
            co_await apply(context, rules, "{}", now);
        }
        co_await metadata::removeOfflineDeadlines(ruvia::redis(context), due);
    }

#ifdef IOT_ENGINE_TESTING
    static std::string evaluationTailForTest() {
        ruvia::db_query query;
        appendEvaluation(query);
        const auto statement = query.compile(ruvia::db_driver::postgresql, ruvia::db_parameter_mode::literal);
        return std::string(statement.sql());
    }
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

    template <typename Rows>
    static ruvia::task<void>
    apply(ruvia::web_worker_context& context, const Rows& rows, std::string_view fallbackData, std::int64_t occurredAtMs) {
        std::vector<Evaluation> evaluations;
        evaluations.reserve(rows.size());
        for (const auto& row : rows) {
            evaluations.push_back(evaluation(row, 1, fallbackData, service::utils::nextUuid(context.template worker_state<service::common::UuidV7State>()), occurredAtMs, {}));
        }
        co_await applyEvaluations(context, evaluations);
    }

    static ruvia::task<void>
    applyEvaluations(ruvia::web_worker_context& context, const std::vector<Evaluation>& evaluations) {
        constexpr std::size_t kBatchSize = 256;
        for (std::size_t begin = 0; begin < evaluations.size(); begin += kBatchSize) {
            co_await applyBatch(context, evaluations, begin, std::min(begin + kBatchSize, evaluations.size()));
        }
    }

    template <typename Row>
    static Evaluation evaluation(
        const Row& row,
        std::size_t offset,
        std::string_view fallbackData,
        std::string recordId,
        std::int64_t occurredAtMs = 0,
        std::string_view receiptId = {}
    ) {
        const auto ruleName = std::string(row[offset + 1].template as<std::string_view>().value_or(std::string_view{}));
        return Evaluation{
            .ruleId = row[offset].template as<std::string>().value_or(std::string{}),
            .ruleName = ruleName,
            .severity = std::string(row[offset + 2].template as<std::string_view>().value_or(std::string_view{})),
            .deviceId = std::string(row[offset + 3].template as<std::string_view>().value_or(std::string_view{})),
            .deviceCode = std::string(row[offset + 4].template as<std::string_view>().value_or(std::string_view{})),
            .matched = row[offset + 5].template as<bool>().value_or(false),
            .silence = row[offset + 6].template as<std::int64_t>().value(),
            .recovery = std::string(row[offset + 7].template as<std::string_view>().value_or(std::string_view{})),
            .recoveryWait = row[offset + 8].template as<std::int64_t>().value(),
            .data = std::string(row[offset + 9].template as<std::string_view>().value_or(fallbackData)),
            .recordId = std::move(recordId),
            .message = ruleName + " 触发告警",
            .occurredAtMs = occurredAtMs,
            .receiptId = std::string(receiptId),
        };
    }

    static ruvia::task<void>
    applyBatch(ruvia::web_worker_context& context, const std::vector<Evaluation>& evaluations, std::size_t begin, std::size_t end) {
        if (begin >= end) {
            co_return;
        }

        ruvia::db_query incoming;
        for (auto index = begin; index < end; ++index) {
            const auto& evaluation = evaluations[index];
            incoming.values({ (ruvia::db_expr::value(std::string_view(evaluation.ruleId))).cast(Type::uuid), (ruvia::db_expr::value(evaluation.matched)).cast(Type::boolean), (ruvia::db_expr::value(std::string_view(evaluation.recordId))).cast(Type::uuid), (ruvia::db_expr::value(std::string_view(evaluation.deviceId))).cast(Type::uuid), (ruvia::db_expr::value(std::string_view(evaluation.severity))).cast(Type::text), (ruvia::db_expr::value(std::string_view(evaluation.message))).cast(Type::text), (ruvia::db_expr::value(std::string_view(evaluation.data))).cast(Type::jsonb), (ruvia::db_expr::value(evaluation.silence)).cast(Type::integer), (ruvia::db_expr::value(std::string_view(evaluation.recovery))).cast(Type::text), (ruvia::db_expr::value(evaluation.recoveryWait)).cast(Type::integer), (ruvia::db_expr::value(std::string_view(evaluation.ruleName))).cast(Type::text), (ruvia::db_expr::value(std::string_view(evaluation.deviceCode))).cast(Type::text), (ruvia::db_expr::value(evaluation.occurredAtMs)).cast(Type::big_int), (ruvia::db_expr::value(std::string_view(evaluation.receiptId))).cast(Type::text) });
        }

        ruvia::db_query stateRows;
        const auto initialRecovery = ruvia::db_expr::case_when(
            { { ruvia::db_expr::table_column("incoming", "matched"), ruvia::db_expr::null() } },
            ruvia::db_expr::call("now")
        );
        stateRows
            .select({ ruvia::db_expr::table_column("incoming", "rule_id"), ruvia::db_expr::table_column("incoming", "matched"), initialRecovery, ruvia::db_expr::call("now"), ruvia::db_expr::call("now") })
            .from("incoming", "incoming");

        using RuleState = persistence::AlertRuleStateEntity;
        auto statesBuilder = ruvia::db(context, "background").template repository<RuleState>().insert_builder();
        const std::array<std::string_view, 5> statesColumns{ RuleState::column<"rule_id">().name(), RuleState::column<"matched">().name(), RuleState::column<"recovery_started_at">().name(), RuleState::column<"last_evaluated_at">().name(), RuleState::column<"updated_at">().name() };
        const auto recoveryStarted = ruvia::db_expr::case_when(
            { { ruvia::db_expr::excluded(service::alert::persistence::AlertRuleStateEntity::column<"matched">().name()), ruvia::db_expr::null() },
              { ruvia::db_expr::table_column("alert_rule_state", service::alert::persistence::AlertRuleStateEntity::column<"matched">().name()), ruvia::db_expr::call("now") } },
            ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("alert_rule_state", service::alert::persistence::AlertRuleStateEntity::column<"recovery_started_at">().name()), ruvia::db_expr::call("now") })
        );
        const std::array<ruvia::borrowed_text, 1> sourceColumns5{ { RuleState::column<"rule_id">().name() } };
        const std::array<ruvia::db_assignment, 4> conflictUpdates6{ { { RuleState::column<"recovery_started_at">().name(), recoveryStarted }, { RuleState::column<"matched">().name(), ruvia::db_expr::excluded(RuleState::column<"matched">().name()) }, { RuleState::column<"last_evaluated_at">().name(), ruvia::db_expr::call("now") }, { RuleState::column<"updated_at">().name(), ruvia::db_expr::call("now") } } };

        statesBuilder.insert_from(statesColumns, stateRows).on_conflict({ .conflict_target_ = sourceColumns5, .update_set_ = conflictUpdates6 }).returning({ { "rule_id", ruvia::db_expr::column(service::alert::persistence::AlertRuleStateEntity::column<"rule_id">().name()) }, { "recovery_started_at", ruvia::db_expr::column(service::alert::persistence::AlertRuleStateEntity::column<"recovery_started_at">().name()) } });

        ruvia::db_query activeRecord;
        activeRecord
            .select((ruvia::db_expr::value(std::int64_t{ 1 })).cast(Type::integer))
            .from(service::alert::persistence::OpenAlertRecordEntity::table_name(), "record")
            .and_where(ruvia::db_expr::table_column("record", service::alert::persistence::OpenAlertRecordEntity::column<"rule_id">().name()) == ruvia::db_expr::table_column("incoming", "rule_id"))
            .and_where(ruvia::db_expr::binary(ruvia::db_expr::table_column("record", service::alert::persistence::OpenAlertRecordEntity::column<"status">().name()), Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("active"), ruvia::db_expr::value("acknowledged") })));
        ruvia::db_query recentRecord;
        const auto silenceWindow = ruvia::db_expr::binary(
            ruvia::db_expr::table_column("incoming", "silence_duration"),
            Op::multiply,
            ruvia::pg_expr::interval("1 second")
        );
        recentRecord
            .select((ruvia::db_expr::value(std::int64_t{ 1 })).cast(Type::integer))
            .from(service::alert::persistence::OpenAlertRecordEntity::table_name(), "record")
            .and_where(ruvia::db_expr::table_column("record", service::alert::persistence::OpenAlertRecordEntity::column<"rule_id">().name()) == ruvia::db_expr::table_column("incoming", "rule_id"))
            .and_where(ruvia::db_expr::table_column("record", service::alert::persistence::OpenAlertRecordEntity::column<"triggered_at">().name()) > ruvia::db_expr::binary(ruvia::db_expr::call("now"), Op::subtract, silenceWindow));

        ruvia::db_query createdRows;
        createdRows
            .select({ ruvia::db_expr::table_column("incoming", "record_id"), ruvia::db_expr::table_column("incoming", "rule_id"), ruvia::db_expr::table_column("incoming", "device_id"), ruvia::db_expr::table_column("incoming", "severity"), (ruvia::db_expr::value("active")).cast(Type::text), ruvia::db_expr::table_column("incoming", "message"), ruvia::db_expr::table_column("incoming", "detail"), ruvia::db_expr::call("now") })
            .from("incoming", "incoming")
            .and_where(ruvia::db_expr::table_column("incoming", "matched"))
            .and_where(ruvia::db_predicate::not_exists(activeRecord))
            .and_where(ruvia::db_predicate::not_exists(recentRecord));
        using Record = persistence::OpenAlertRecordEntity;
        auto createdBuilder = ruvia::db(context, "background").template repository<Record>().insert_builder();
        const std::array<std::string_view, 8> createdColumns{ Record::column<"id">().name(), Record::column<"rule_id">().name(), Record::column<"device_id">().name(), Record::column<"severity">().name(), Record::column<"status">().name(), Record::column<"message">().name(), Record::column<"detail">().name(), Record::column<"triggered_at">().name() };
        createdBuilder.insert_from(createdColumns, createdRows).on_conflict({ .do_nothing_ = true }).returning({ { "id", ruvia::db_expr::column(service::alert::persistence::OpenAlertRecordEntity::column<"id">().name()) }, { "rule_id", ruvia::db_expr::column(service::alert::persistence::OpenAlertRecordEntity::column<"rule_id">().name()) } });

        auto resolvedBuilder = ruvia::db(context, "background").template repository<service::alert::persistence::OpenAlertRecordEntity>().update_builder("record");
        const auto reverseReady = ruvia::db_expr::binary(
            ruvia::db_expr::binary(ruvia::db_expr::table_column("incoming", "recovery_condition"), Op::equal, ruvia::db_expr::value("reverse")),
            Op::and_,
            ruvia::db_expr::binary(
                ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::table_column("states", "recovery_started_at")),
                Op::and_,
                ruvia::db_expr::binary(
                    ruvia::db_expr::table_column("states", "recovery_started_at"),
                    Op::less_equal,
                    ruvia::db_expr::binary(
                        ruvia::db_expr::call("now"),
                        Op::subtract,
                        ruvia::db_expr::binary(
                            ruvia::db_expr::table_column("incoming", "recovery_wait_seconds"),
                            Op::multiply,
                            ruvia::pg_expr::interval("1 second")
                        )
                    )
                )
            )
        );
        const auto autoSuffix = ruvia::db_expr::call(
            "substring",
            { ruvia::db_expr::table_column("incoming", "recovery_condition"),
              (ruvia::db_expr::value(6)).cast(Type::integer) }
        );
        const auto autoSeconds = (ruvia::db_expr::null_if(autoSuffix, (ruvia::db_expr::value("")).cast(Type::text))).cast(Type::integer);
        const auto autoWait = ruvia::db_expr::coalesce({ autoSeconds, (ruvia::db_expr::value(0)).cast(Type::integer) });
        const auto autoWindow = ruvia::db_expr::binary(
            ruvia::db_expr::greatest({ (ruvia::db_expr::value(0)).cast(Type::integer), autoWait }),
            Op::multiply,
            ruvia::pg_expr::interval("1 second")
        );
        const auto autoReady = ruvia::db_expr::binary(
            ruvia::db_expr::binary(ruvia::db_expr::table_column("incoming", "recovery_condition"), Op::like, ruvia::db_expr::value("auto_%")),
            Op::and_,
            ruvia::db_expr::binary(
                ruvia::db_expr::table_column("record", service::alert::persistence::OpenAlertRecordEntity::column<"triggered_at">().name()),
                Op::less_equal,
                ruvia::db_expr::binary(ruvia::db_expr::call("now"), Op::subtract, autoWindow)
            )
        );
        ruvia::pg_write_query_builder(resolvedBuilder.set(service::alert::persistence::OpenAlertRecordEntity::column<"status">().set((ruvia::db_expr::value("resolved")).cast(Type::text))).set(service::alert::persistence::OpenAlertRecordEntity::column<"resolved_at">().set_now()).set(service::alert::persistence::OpenAlertRecordEntity::column<"updated_at">().set_now())).update_from_cte("incoming", "incoming").builder().join_cte(ruvia::db_join_type::inner, "states", "states", ruvia::db_expr::table_column("states", "rule_id") == ruvia::db_expr::table_column("incoming", "rule_id")).and_where(ruvia::db_expr::table_column("incoming", "matched").is_false()).and_where(ruvia::db_expr::table_column("record", service::alert::persistence::OpenAlertRecordEntity::column<"rule_id">().name()) == ruvia::db_expr::table_column("incoming", "rule_id")).and_where(ruvia::db_expr::binary(ruvia::db_expr::table_column("record", service::alert::persistence::OpenAlertRecordEntity::column<"status">().name()), Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("active"), ruvia::db_expr::value("acknowledged") })).is_true()).and_where(reverseReady.is_true() || autoReady.is_true()).returning({ { "id", ruvia::db_expr::table_column("record", service::alert::persistence::OpenAlertRecordEntity::column<"id">().name()) }, { "rule_id", ruvia::db_expr::table_column("incoming", "rule_id") } });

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
        const auto jsonKey = [&queuedRows](std::string_view key) {
            return (ruvia::db_expr::value(key)).cast(Type::text);
        };
        const auto alertObject = ruvia::pg_expr::jsonb_build_object({ jsonKey("id"), ruvia::db_expr::table_column("changes", "id"), jsonKey("ruleId"), ruvia::db_expr::table_column("incoming", "rule_id"), jsonKey("ruleName"), ruvia::db_expr::table_column("incoming", "rule_name"), jsonKey("severity"), ruvia::db_expr::table_column("incoming", "severity"), jsonKey("status"), ruvia::db_expr::table_column("changes", "status") });
        const auto eventData = ruvia::pg_expr::jsonb_build_object({ jsonKey("alert"), alertObject, jsonKey("values"), ruvia::db_expr::table_column("incoming", "detail") });
        queuedRows
            .select({ ruvia::db_expr::table_column("changes", "id"), ruvia::db_expr::table_column("changes", "event_type"), ruvia::db_expr::table_column("changes", "rule_id"), ruvia::db_expr::table_column("incoming", "device_id"), ruvia::db_expr::table_column("incoming", "device_code"), ruvia::db_expr::table_column("incoming", "occurred_at_ms"), eventData })
            .from("changes", "changes")
            .join(ruvia::db_join_type::inner, "incoming", "incoming", ruvia::db_expr::table_column("incoming", "rule_id") == ruvia::db_expr::table_column("changes", "rule_id"));
        using Outbox = persistence::AlertEventOutboxEntity;
        auto queuedBuilder = ruvia::db(context, "background").template repository<Outbox>().insert_builder();
        const std::array<std::string_view, 7> queuedColumns{ Outbox::column<"event_id">().name(), Outbox::column<"event_type">().name(), Outbox::column<"rule_id">().name(), Outbox::column<"device_id">().name(), Outbox::column<"device_code">().name(), Outbox::column<"occurred_at_ms">().name(), Outbox::column<"data">().name() };
        const std::array<ruvia::borrowed_text, 2> sourceColumns7{ { Outbox::column<"event_id">().name(), Outbox::column<"event_type">().name() } };
        queuedBuilder.insert_from(queuedColumns, queuedRows).on_conflict({ .conflict_target_ = sourceColumns7, .do_nothing_ = true }).returning({ { "event_id", ruvia::db_expr::column(service::alert::persistence::AlertEventOutboxEntity::column<"event_id">().name()) }, { "event_type", ruvia::db_expr::column(service::alert::persistence::AlertEventOutboxEntity::column<"event_type">().name()) }, { "rule_id", ruvia::db_expr::column(service::alert::persistence::AlertEventOutboxEntity::column<"rule_id">().name()) }, { "device_id", ruvia::db_expr::column(service::alert::persistence::AlertEventOutboxEntity::column<"device_id">().name()) }, { "device_code", ruvia::db_expr::column(service::alert::persistence::AlertEventOutboxEntity::column<"device_code">().name()) }, { "occurred_at_ms", ruvia::db_expr::column(service::alert::persistence::AlertEventOutboxEntity::column<"occurred_at_ms">().name()) }, { "data", ruvia::db_expr::column(service::alert::persistence::AlertEventOutboxEntity::column<"data">().name()) }, { "created_at", ruvia::db_expr::column(service::alert::persistence::AlertEventOutboxEntity::column<"created_at">().name()) } });

        ruvia::db_query queuedBarrier;
        queuedBarrier
            .select((ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() })).as("queued_count"))
            .from("queued");
        ruvia::db_query receiptedRows;
        receiptedRows
            .select({ (ruvia::db_expr::null_if((ruvia::db_expr::table_column("incoming", "receipt_id")).cast(Type::text), (ruvia::db_expr::value("")).cast(Type::text))).cast(Type::uuid), ruvia::db_expr::table_column("incoming", "device_id") })
            .distinct()
            .from("incoming", "incoming")
            .join(ruvia::db_join_type::cross, queuedBarrier, "queued_barrier", {})
            .and_where(ruvia::db_expr::table_column("incoming", "receipt_id") != (ruvia::db_expr::value("")).cast(Type::text))
            .and_where(ruvia::db_expr::table_column("queued_barrier", "queued_count") >= (ruvia::db_expr::value(std::int64_t{ 0 })).cast(Type::big_int));
        using Receipt = persistence::AlertEvaluationReceiptEntity;
        auto receiptedBuilder = ruvia::db(context, "background").template repository<Receipt>().insert_builder();
        const std::array<std::string_view, 2> receiptedColumns{ Receipt::column<"message_id">().name(), Receipt::column<"device_id">().name() };
        const std::array<ruvia::borrowed_text, 1> sourceColumns8{ { Receipt::column<"message_id">().name() } };
        receiptedBuilder.insert_from(receiptedColumns, receiptedRows).on_conflict({ .conflict_target_ = sourceColumns8, .do_nothing_ = true }).returning({ { "message_id", ruvia::db_expr::column(service::alert::persistence::AlertEvaluationReceiptEntity::column<"message_id">().name()) } });

        ruvia::db_query receiptedCount;
        receiptedCount
            .select(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() }))
            .from("receipted");
        auto prunedBuilder = ruvia::db(context, "background").template repository<service::alert::persistence::AlertEvaluationReceiptEntity>().delete_builder();
        prunedBuilder.and_where(ruvia::db_expr::column(service::alert::persistence::AlertEvaluationReceiptEntity::column<"created_at">().name()) < ruvia::db_expr::binary(ruvia::db_expr::call("now"), Op::subtract, ruvia::pg_expr::interval("7 days")))
            .and_where(ruvia::db_expr::subquery(receiptedCount) >= (ruvia::db_expr::value(std::int64_t{ 0 })).cast(Type::big_int))
            .returning({ { "message_id", ruvia::db_expr::column(service::alert::persistence::AlertEvaluationReceiptEntity::column<"message_id">().name()) } });

        ruvia::db_query relevant;
        relevant
            .select(ruvia::db_expr::table_column("incoming", "rule_id"))
            .distinct()
            .from("incoming", "incoming");
        ruvia::db_query deliverable;
        deliverable
            .select({ ruvia::db_expr::table_column("queued", "event_id"), ruvia::db_expr::table_column("queued", "event_type"), ruvia::db_expr::table_column("queued", "rule_id"), ruvia::db_expr::table_column("queued", "device_id"), ruvia::db_expr::table_column("queued", "device_code"), ruvia::db_expr::table_column("queued", "occurred_at_ms"), ruvia::db_expr::table_column("queued", "data"), ruvia::db_expr::table_column("queued", "created_at") })
            .from("queued", "queued");
        ruvia::db_query existingDeliverable;
        existingDeliverable
            .select({ ruvia::db_expr::table_column("outbox", service::alert::persistence::AlertEventOutboxEntity::column<"event_id">().name()), ruvia::db_expr::table_column("outbox", service::alert::persistence::AlertEventOutboxEntity::column<"event_type">().name()), ruvia::db_expr::table_column("outbox", service::alert::persistence::AlertEventOutboxEntity::column<"rule_id">().name()), ruvia::db_expr::table_column("outbox", service::alert::persistence::AlertEventOutboxEntity::column<"device_id">().name()), ruvia::db_expr::table_column("outbox", service::alert::persistence::AlertEventOutboxEntity::column<"device_code">().name()), ruvia::db_expr::table_column("outbox", service::alert::persistence::AlertEventOutboxEntity::column<"occurred_at_ms">().name()), ruvia::db_expr::table_column("outbox", service::alert::persistence::AlertEventOutboxEntity::column<"data">().name()), ruvia::db_expr::table_column("outbox", service::alert::persistence::AlertEventOutboxEntity::column<"created_at">().name()) })
            .from(service::alert::persistence::AlertEventOutboxEntity::table_name(), "outbox")
            .join(ruvia::db_join_type::inner, "relevant", "relevant", ruvia::db_expr::table_column("outbox", service::alert::persistence::AlertEventOutboxEntity::column<"rule_id">().name()) == ruvia::db_expr::table_column("relevant", "rule_id"));
        deliverable.combine(ruvia::db_set_operation::union_all, existingDeliverable);

        ruvia::db_query pruneBarrier;
        pruneBarrier
            .select((ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() })).as("pruned_count"))
            .from("pruned");

        auto resultBuilder = ruvia::db(context, "background").template repository<service::alert::persistence::AlertEventOutboxEntity>().query_builder("deliverable");
        const std::array<ruvia::borrowed_text, 14> sourceColumns9{ { "rule_id", "matched", "record_id", "device_id", "severity", "message", "detail", "silence_duration", "recovery_condition", "recovery_wait_seconds", "rule_name", "device_code", "occurred_at_ms", "receipt_id" } };
        ruvia::pg_query_builder(resultBuilder).with("incoming", incoming, { .columns_ = sourceColumns9 }).with("states", statesBuilder.query()).with("created", createdBuilder.query()).with("resolved", resolvedBuilder.query()).with("changes", changes, { .materialization_ = ruvia::pg_materialization::materialized }).with("queued", queuedBuilder.query()).with("receipted", receiptedBuilder.query()).with("pruned", prunedBuilder.query()).with("relevant", relevant).with("deliverable", deliverable).with("prune_barrier", pruneBarrier).builder().select({ { "value0", (ruvia::db_expr::table_column("deliverable", "event_id")).cast(Type::text) }, { "event_type", ruvia::db_expr::table_column("deliverable", "event_type") }, { "value2", (ruvia::db_expr::table_column("deliverable", "device_id")).cast(Type::text) }, { "device_code", ruvia::db_expr::table_column("deliverable", "device_code") }, { "value4", ruvia::db_expr::table_column("deliverable", "occurred_at_ms") }, { "value5", (ruvia::db_expr::table_column("deliverable", "data")).cast(Type::text) } }).from_cte("deliverable").join_cte(ruvia::db_join_type::cross, "prune_barrier", "prune_barrier", {}).and_where(ruvia::db_expr::table_column("prune_barrier", "pruned_count") >= (ruvia::db_expr::value(std::int64_t{ 0 })).cast(Type::big_int)).order_by(ruvia::db_expr::table_column("deliverable", "created_at")).add_order_by(ruvia::db_expr::table_column("deliverable", "event_id"));

        const auto events = co_await resultBuilder.get_raw_many();
        if (!events.empty()) {
            co_await service::live::notifyOutboxIfWorker(context);
        }
        auto backgroundDb = ruvia::db(context, "background");
        co_await publishOutboxRows(context, backgroundDb, events);
    }

    template <typename Database, typename Rows>
    static ruvia::task<void> publishOutboxRows(
        ruvia::web_worker_context& context,
        Database& database,
        const Rows& events
    ) {
        if (events.empty()) {
            co_return;
        }
        const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
        thread_local std::string publishSha1;
        (void)co_await service::utils::redis::evalShaPipeline(
            ruvia::redis(context),
            publishSha1,
            service::access::persistence::kPublishEventScript,
            "publish alert outbox",
            [&](auto& pipeline, std::string_view scriptSha) {
                for (const auto& event : events) {
                    const auto occurredAt = event[4].template as<std::int64_t>();
                    if (!occurredAt) {
                        throw std::runtime_error("invalid alert outbox timestamp");
                    }
                    service::access::event::queue(
                        pipeline,
                        identity.channels,
                        scriptSha,
                        event[0].template as<std::string_view>().value_or(std::string_view{}),
                        event[1].template as<std::string_view>().value_or(std::string_view{}),
                        event[2].template as<std::string_view>().value_or(std::string_view{}),
                        event[3].template as<std::string_view>().value_or(std::string_view{}),
                        *occurredAt,
                        event[5].template as<std::string_view>().value_or(std::string_view{}),
                        identity.instanceId
                    );
                }
            }
        );

        std::vector<ruvia::db_expr> keys;
        keys.reserve(events.size());
        for (const auto& event : events) {
            keys.push_back(ruvia::db_tuple({ (ruvia::db_expr::value(event[0].template as<std::string_view>().value_or(std::string_view{}))).cast(Type::uuid), (ruvia::db_expr::value(event[1].template as<std::string_view>().value_or(std::string_view{}))).cast(Type::text) }));
        }
        auto removeBuilder = database.template repository<service::alert::persistence::AlertEventOutboxEntity>().delete_builder();
        removeBuilder.and_where(ruvia::db_expr::binary(ruvia::db_tuple({ ruvia::db_expr::column(service::alert::persistence::AlertEventOutboxEntity::column<"event_id">().name()), ruvia::db_expr::column(service::alert::persistence::AlertEventOutboxEntity::column<"event_type">().name()) }), Op::in, ruvia::db_expr::list(keys)).is_true());
        (void)co_await removeBuilder.execute();
    }

    static ruvia::task<void> drainOutbox(ruvia::web_worker_context& context) {
        using Outbox = service::alert::persistence::AlertEventOutboxEntity;
        while (true) {
            const bool published = co_await ruvia::db(context, "background").in_transaction([&context](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
                auto eventsQueryBuilder = transaction.template repository<Outbox>().query_builder();
                eventsQueryBuilder
                    .select({
                        { "event_id", (ruvia::db_expr::column(Outbox::column<"event_id">().name())).cast(Type::text) },
                        { "event_type", ruvia::db_expr::column(Outbox::column<"event_type">().name()) },
                        { "device_id", (ruvia::db_expr::column(Outbox::column<"device_id">().name())).cast(Type::text) },
                        { "device_code", ruvia::db_expr::column(Outbox::column<"device_code">().name()) },
                        { "occurred_at_ms", ruvia::db_expr::column(Outbox::column<"occurred_at_ms">().name()) },
                        { "data", (ruvia::db_expr::column(Outbox::column<"data">().name())).cast(Type::text) },
                    })
                    .order_by(ruvia::db_expr::column(Outbox::column<"created_at">().name()))
                    .add_order_by(ruvia::db_expr::column(Outbox::column<"event_id">().name()))
                    .limit(256)
                    .lock({ .mode_ = ruvia::db_row_lock::update, .skip_locked_ = true });
                const auto events = co_await eventsQueryBuilder.get_raw_many();
                if (events.empty()) {
                    co_return false;
                }
                co_await publishOutboxRows(context, transaction, events);
                co_return true;
            });
            if (!published) {
                co_return;
            }
        }
    }

    static std::int64_t nowMilliseconds() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::system_clock::now().time_since_epoch()
        )
            .count();
    }

    static ruvia::db_query offlineEvaluationQuery(const std::set<std::string, std::less<>>& ruleIds) {
        ruvia::db_query requested;
        for (const auto& id : ruleIds) {
            requested.values({ (ruvia::db_expr::value(id)).cast(Type::uuid) });
        }
        ruvia::db_query rules;
        rules.select({ ((ruvia::db_expr::value(0)).cast(Type::big_int)).as("input_sequence"), ruvia::db_expr::star("rule"), (ruvia::db_expr::table_column("device", service::configuration::persistence::DeviceEntity::column<"name">().name())).as("device_name"), (ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("device", service::configuration::persistence::DeviceEntity::column<"protocol_params">().name()), "device_code")).as("device_code") })
            .from("requested")
            .join(ruvia::db_join_type::inner, service::alert::persistence::AlertRuleEntity::table_name(), "rule", ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"id">().name()) == ruvia::db_expr::table_column("requested", "rule_id"))
            .join(ruvia::db_join_type::inner, service::configuration::persistence::DeviceEntity::table_name(), ruvia::db_expr::table_column("device", service::configuration::persistence::DeviceEntity::column<"id">().name()) == ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"device_id">().name()));
        activeRules(rules);
        ruvia::db_query samples;
        samples.select({ ruvia::db_expr::star("rules"), ruvia::db_expr::table_column("state", service::alert::persistence::AlertInputStateEntity::column<"data">().name()), (ruvia::db_expr::call("to_timestamp", { ruvia::db_expr::binary((ruvia::db_expr::table_column("state", service::alert::persistence::AlertInputStateEntity::column<"observed_at_ms">().name())).cast(Type::double_), Op::divide, ruvia::db_expr::value(1000.0)) })).as("observed_at"), ruvia::db_expr::table_column("state", service::alert::persistence::AlertInputStateEntity::column<"previous_data">().name()) })
            .from("rules")
            .join(ruvia::db_join_type::left, service::alert::persistence::AlertInputStateEntity::table_name(), "state", ruvia::db_expr::table_column("state", service::alert::persistence::AlertInputStateEntity::column<"device_id">().name()) == ruvia::db_expr::table_column("rules", "device_id"));
        ruvia::db_query query;

        const std::array<ruvia::borrowed_text, 1> sourceColumns10{ { service::alert::persistence::AlertRuleStateEntity::column<"rule_id">().name() } };
        query.with("requested", requested, { .columns_ = sourceColumns10 }).with("rules", rules).with("samples", samples);
        appendEvaluation(query);
        return query;
    }

    static ruvia::db_query telemetryEvaluationQuery(const std::vector<const service::message::ParsedDeviceMessage*>& messages, const std::vector<std::string_view>& previousData) {
        ruvia::db_query input;
        for (std::size_t i = 0; i < messages.size(); ++i) {
            input.values({ (ruvia::db_expr::value(static_cast<std::int64_t>(i))).cast(Type::big_int), (ruvia::db_expr::value(messages[i]->messageId)).cast(Type::uuid), (ruvia::db_expr::value(messages[i]->deviceId)).cast(Type::uuid), (ruvia::db_expr::value(messages[i]->valuesJson)).cast(Type::jsonb), (ruvia::db_expr::value(previousData[i])).cast(Type::jsonb), (ruvia::db_expr::value(messages[i]->observedAtMs)).cast(Type::big_int) });
        }
        ruvia::db_query rules;
        rules.select({ ruvia::db_expr::table_column("input", "input_sequence"), ruvia::db_expr::star("rule"), (ruvia::db_expr::table_column("device", service::configuration::persistence::DeviceEntity::column<"name">().name())).as("device_name"), (ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("device", service::configuration::persistence::DeviceEntity::column<"protocol_params">().name()), "device_code")).as("device_code"), (ruvia::db_expr::table_column("input", service::alert::persistence::AlertInputStateEntity::column<"data">().name())).as("input_data"), ruvia::db_expr::table_column("input", service::alert::persistence::AlertInputStateEntity::column<"observed_at_ms">().name()), ruvia::db_expr::table_column("input", service::alert::persistence::AlertInputStateEntity::column<"previous_data">().name()) })
            .from("input")
            .join(ruvia::db_join_type::inner, service::alert::persistence::AlertRuleEntity::table_name(), "rule", ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"device_id">().name()) == ruvia::db_expr::table_column("input", service::alert::persistence::AlertInputStateEntity::column<"device_id">().name()))
            .join(ruvia::db_join_type::inner, service::configuration::persistence::DeviceEntity::table_name(), ruvia::db_expr::table_column("device", service::configuration::persistence::DeviceEntity::column<"id">().name()) == ruvia::db_expr::table_column("rule", service::alert::persistence::AlertRuleEntity::column<"device_id">().name()))
            .join(ruvia::db_join_type::left, service::alert::persistence::AlertEvaluationReceiptEntity::table_name(), "receipt", ruvia::db_expr::table_column("receipt", service::alert::persistence::AlertEvaluationReceiptEntity::column<"message_id">().name()) == ruvia::db_expr::table_column("input", service::alert::persistence::AlertInputStateEntity::column<"message_id">().name()))
            .and_where(ruvia::db_expr::table_column("receipt", service::alert::persistence::AlertEvaluationReceiptEntity::column<"message_id">().name()).is_null());
        activeRules(rules);
        ruvia::db_query samples;
        samples.select({ ruvia::db_expr::star("rules"), (ruvia::db_expr::table_column("rules", "input_data")).as("data"), (ruvia::db_expr::call("to_timestamp", { ruvia::db_expr::binary((ruvia::db_expr::table_column("rules", "observed_at_ms")).cast(Type::double_), Op::divide, ruvia::db_expr::value(1000.0)) })).as("observed_at") }).from("rules");
        ruvia::db_query query;

        const std::array<ruvia::borrowed_text, 6> sourceColumns11{ { "input_sequence", service::alert::persistence::AlertInputStateEntity::column<"message_id">().name(), service::alert::persistence::AlertInputStateEntity::column<"device_id">().name(), service::alert::persistence::AlertInputStateEntity::column<"data">().name(), service::alert::persistence::AlertInputStateEntity::column<"previous_data">().name(), service::alert::persistence::AlertInputStateEntity::column<"observed_at_ms">().name() } };
        query.with("input", input, { .columns_ = sourceColumns11 }).with("rules", rules).with("samples", samples);
        appendEvaluation(query);
        return query;
    }

    static void activeRules(auto& target) {
        using Rule = service::alert::persistence::AlertRuleEntity;
        using Device = service::configuration::persistence::DeviceEntity;
        target.and_where(ruvia::db_expr::table_column("rule", Rule::column<"deleted_at">().name()).is_null())
            .and_where(ruvia::db_expr::table_column("rule", Rule::column<"status">().name()) == ruvia::db_expr::value("enabled"))
            .and_where(ruvia::db_expr::table_column("device", Device::column<"deleted_at">().name()).is_null())
            .and_where(ruvia::db_expr::table_column("device", Device::column<"status">().name()) == ruvia::db_expr::value("enabled"));
    }

    static ruvia::db_expr conditionText(std::string_view key) {
        return ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("condition", "value"), key);
    }

    static ruvia::db_expr sampleValue(std::string_view column) {
        return ruvia::pg_expr::json_get_text(ruvia::pg_expr::binary(ruvia::pg_expr::json_get(ruvia::db_expr::table_column("samples", column), "values"), ruvia::pg_binary_operator::json_get, conditionText("elementKey")), "value");
    }

    static void appendEvaluation(Query& query) {
        using Rule = service::alert::persistence::AlertRuleEntity;
        Query numbers;
        const auto duration = conditionText("duration");
        const auto threshold = conditionText("value");
        const auto rate = conditionText("changeRate");
        const auto bit = conditionText("bitIndex");
        numbers.select({ (ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(duration, "^[0-9]{1,10}$"), (ruvia::db_expr::least({ ruvia::db_expr::greatest({ (duration).cast(Type::big_int), ruvia::db_expr::value(1) }), ruvia::db_expr::value(86400) })).cast(Type::integer) } })).as("duration_seconds"), (ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::call("length", { ruvia::db_expr::coalesce({ threshold, ruvia::db_expr::value("") }) }), Op::less_equal, ruvia::db_expr::value(64)), Op::and_, ruvia::pg_expr::regex(threshold, "^-?[0-9]+([.][0-9]+)?$")), (threshold).cast(Type::numeric) } })).as("threshold_value"), (ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, rate), Op::or_, ruvia::db_expr::binary(rate, Op::equal, ruvia::db_expr::value(""))), (ruvia::db_expr::value(0)).cast(Type::numeric) }, { ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::call("length", { rate }), Op::less_equal, ruvia::db_expr::value(64)), Op::and_, ruvia::pg_expr::regex(rate, "^[0-9]+([.][0-9]+)?$")), (rate).cast(Type::numeric) } })).as("change_rate"), (ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(bit, "^([0-9]|[1-5][0-9]|6[0-2])$"), (bit).cast(Type::integer) } })).as("bit_index") });
        Query current;
        const auto raw = sampleValue("data");
        const auto hasBit = ruvia::pg_expr::json_has_key(ruvia::db_expr::table_column("condition", "value"), "bitIndex");
        const auto validBit = ruvia::db_expr::binary(ruvia::db_expr::binary(hasBit, Op::and_, ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::table_column("condition_number", "bit_index"))), Op::and_, ruvia::pg_expr::regex(raw, "^-?[0-9]+$"));
        current.select({ (ruvia::db_expr::case_when({ { validBit, (ruvia::db_expr::binary(ruvia::db_expr::call("int8shr", { (raw).cast(Type::big_int), ruvia::db_expr::table_column("condition_number", "bit_index") }), Op::bit_and, (ruvia::db_expr::value(1)).cast(Type::big_int))).cast(Type::text) }, { hasBit, ruvia::db_expr::null() } }, raw)).as("text_value"), (ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(raw, "^-?[0-9]+([.][0-9]+)?$"), (raw).cast(Type::numeric) } })).as("numeric_value") });
        Query previous;
        const auto priorRaw = sampleValue("previous_data");
        previous.select((ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(priorRaw, "^-?[0-9]+([.][0-9]+)?$"), (priorRaw).cast(Type::numeric) } })).as("numeric_value"));
        ruvia::pg_query conditions;
        const auto numeric = ruvia::db_expr::table_column("current_value", "numeric_value");
        const auto priorNumeric = ruvia::db_expr::table_column("previous_value", "numeric_value");
        const auto expected = ruvia::db_expr::table_column("condition_number", "threshold_value");
        const auto changeRate = ruvia::db_expr::table_column("condition_number", "change_rate");
        std::vector<ruvia::db_case_branch> thresholdCases;
        for (const auto& [name, op] : std::array<std::pair<std::string_view, Op>, 4>{ { { ">", Op::greater }, { ">=", Op::greater_equal }, { "<", Op::less }, { "<=", Op::less_equal } } }) {
            thresholdCases.push_back({ ruvia::db_expr::binary(conditionText("operator"), Op::equal, ruvia::db_expr::value(name)), ruvia::db_expr::coalesce({ ruvia::db_expr::binary(numeric, op, expected), ruvia::db_expr::value(false) }) });
        }
        for (const auto& [name, op] : std::array<std::pair<std::string_view, Op>, 2>{ { { "==", Op::equal }, { "!=", Op::not_equal } } }) {
            thresholdCases.push_back({ ruvia::db_expr::binary(conditionText("operator"), Op::equal, ruvia::db_expr::value(name)), ruvia::db_expr::binary(ruvia::db_expr::table_column("current_value", "text_value"), op, conditionText("value")) });
        }
        const auto delta = ruvia::db_expr::binary(ruvia::db_expr::call("abs", { ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::binary(numeric, Op::subtract, priorNumeric), Op::divide, priorNumeric), Op::multiply, ruvia::db_expr::value(100)) }), Op::greater_equal, changeRate);
        const auto missingRate = ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, priorNumeric), Op::or_, ruvia::db_expr::binary(priorNumeric, Op::equal, ruvia::db_expr::value(0))), Op::or_, ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, numeric), Op::or_, ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, changeRate)));
        const auto direction = ruvia::db_expr::coalesce({ conditionText("changeDirection"), ruvia::db_expr::value("any") });
        const auto rateMatched = ruvia::db_expr::case_when({ { missingRate, ruvia::db_expr::value(false) }, { ruvia::db_expr::binary(direction, Op::equal, ruvia::db_expr::value("rise")), ruvia::db_expr::binary(ruvia::db_expr::binary(numeric, Op::greater, priorNumeric), Op::and_, delta) }, { ruvia::db_expr::binary(direction, Op::equal, ruvia::db_expr::value("fall")), ruvia::db_expr::binary(ruvia::db_expr::binary(numeric, Op::less, priorNumeric), Op::and_, delta) } }, delta);
        const auto offline = ruvia::db_expr::binary(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::table_column("samples", "observed_at")), Op::or_, ruvia::db_expr::binary(ruvia::db_expr::table_column("samples", "observed_at"), Op::less, ruvia::db_expr::binary(ruvia::db_expr::call("now"), Op::subtract, ruvia::db_expr::binary(ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("condition_number", "duration_seconds"), ruvia::db_expr::value(300) }), Op::multiply, ruvia::pg_expr::interval("1 second")))));
        const auto kind = conditionText("type");
        const std::array<ruvia::pg_source_column, 1> sourceColumns12{ { { .name_ = "value" } } };
        conditions.select({ ruvia::db_expr::star("samples"), (ruvia::db_expr::table_column("condition", "value")).as("condition"), (ruvia::db_expr::case_when({ { ruvia::db_expr::binary(kind, Op::equal, ruvia::db_expr::value("offline")), offline }, { ruvia::db_expr::binary(kind, Op::equal, ruvia::db_expr::value("threshold")), ruvia::db_expr::case_when(thresholdCases, ruvia::db_expr::value(false)) }, { ruvia::db_expr::binary(kind, Op::equal, ruvia::db_expr::value("rate_of_change")), rateMatched } }, ruvia::db_expr::value(false))).as("condition_matched") })
            .from("samples")

            .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::table_column("samples", "conditions") }), "condition", {}, { .lateral_ = true, .columns_ = sourceColumns12 })
            .join(ruvia::pg_join_type::left, numbers, "condition_number", ruvia::db_expr::value(true), { .lateral_ = true })
            .join(ruvia::pg_join_type::left, current, "current_value", ruvia::db_expr::value(true), { .lateral_ = true })
            .join(ruvia::pg_join_type::left, previous, "previous_value", ruvia::db_expr::value(true), { .lateral_ = true });
        Query evaluated;
        for (const auto name : { std::string_view{ "input_sequence" }, Rule::column<"id">().name(), Rule::column<"name">().name(), Rule::column<"severity">().name(), Rule::column<"device_id">().name(), std::string_view{ "device_code" }, Rule::column<"silence_duration">().name(), Rule::column<"recovery_condition">().name(), Rule::column<"recovery_wait_seconds">().name(), std::string_view{ "data" } }) {
            evaluated.add_select(ruvia::db_expr::column(name)).add_group_by(ruvia::db_expr::column(name));
        }
        evaluated.add_select((ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::column(Rule::column<"logic">().name()), Op::equal, ruvia::db_expr::value("and")), ruvia::pg_expr::bool_and(ruvia::db_expr::column("condition_matched")) } }, ruvia::pg_expr::bool_or(ruvia::db_expr::column("condition_matched")))).as("matched"))
            .from("conditions")
            .add_group_by(ruvia::db_expr::column(Rule::column<"logic">().name()));
        query.with("conditions", conditions).with("evaluated", evaluated).select({ ruvia::db_expr::column("input_sequence"), (ruvia::db_expr::column(Rule::column<"id">().name())).cast(Type::text), ruvia::db_expr::column(Rule::column<"name">().name()), ruvia::db_expr::column(Rule::column<"severity">().name()), (ruvia::db_expr::column(Rule::column<"device_id">().name())).cast(Type::text), ruvia::db_expr::coalesce({ ruvia::db_expr::column("device_code"), ruvia::db_expr::value("") }), ruvia::db_expr::column("matched"), ruvia::db_expr::column(Rule::column<"silence_duration">().name()), ruvia::db_expr::column(Rule::column<"recovery_condition">().name()), ruvia::db_expr::column(Rule::column<"recovery_wait_seconds">().name()), (ruvia::db_expr::coalesce({ ruvia::db_expr::column("data"), (ruvia::db_expr::value("{}")).cast(Type::jsonb) })).cast(Type::text) }).from("evaluated").add_order_by(ruvia::db_expr::column("input_sequence")).add_order_by(ruvia::db_expr::column(Rule::column<"id">().name()));
    }
};

} // namespace service::alert
