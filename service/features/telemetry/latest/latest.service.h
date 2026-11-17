#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <db_query.h>
#include <db_repository.h>
#include <limits>
#include <map>
#include <optional>
#include <redis_executor.h>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <task.h>
#include <tuple>
#include <vector>
#include <web_worker.h>

#include "service/common/http.h"
#include "service/common/message.h"
#include "service/common/worker.h"
#include "service/features/live/live.service.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/telemetry/latest/latest.entity.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
#include "service/utils/startup.h"

namespace service::telemetry::latest {

inline constexpr std::string_view kOnlineDeadlinesBase =
    "iot:v2:schedule:device:online-deadlines";

// Publishes realtime changes of the given devices; empty ids mean every device.
template <typename Redis>
ruvia::task<void> publishRealtimeChange(const Redis& redis, const service::message::RedisChannelScope& scope, std::span<const std::string> ids = {}) {
    co_await service::live::publish(redis, scope, service::message::live::topic::kDeviceRealtime, ids);
}

inline std::string onlineDeadlinesKey() {
    return std::string(kOnlineDeadlinesBase);
}

// Runs one EVALSHA per call in a single pipeline and returns each integer
// reply. The SHA is cached per worker thread by the caller; a NOSCRIPT reply
// means that call did not run, so the script is loaded again and exactly those
// calls are retried once.
template <typename Redis>
ruvia::task<std::vector<std::int64_t>> evalBatch(const Redis& redis, std::string_view script, std::string& sha, std::size_t keyCount, const std::vector<std::vector<std::string>>& calls, std::string_view operation) {
    std::vector<std::int64_t> results(calls.size(), 0);
    std::vector<std::size_t> pending(calls.size());
    for (std::size_t index = 0; index < calls.size(); ++index) {
        pending[index] = index;
    }
    const auto keyCountText = std::to_string(keyCount);
    std::vector<std::string_view> command;
    for (int attempt = 0; attempt < 2 && !pending.empty(); ++attempt) {
        if (sha.empty()) {
            sha = std::string(co_await redis.script_load(script));
        }
        auto pipeline = redis.pipeline();
        for (const auto index : pending) {
            const auto& call = calls[index];
            command.clear();
            command.reserve(3 + call.size());
            command.insert(command.end(), { "EVALSHA", sha, keyCountText });
            command.insert(command.end(), call.begin(), call.end());
            pipeline.command(std::span<const std::string_view>(command));
        }
        const auto replies = co_await std::move(pipeline).exec();
        std::vector<std::size_t> missing;
        for (std::size_t position = 0; position < replies.size() && position < pending.size(); ++position) {
            const auto& reply = replies[position];
            if (reply.kind() == ruvia::redis_value::kind_type::integer) {
                results[pending[position]] = reply.integer();
            } else if (attempt == 0 && reply.kind() == ruvia::redis_value::kind_type::error && reply.error().starts_with("NOSCRIPT")) {
                missing.push_back(pending[position]);
            } else {
                service::utils::redis::throwValue(operation, reply);
            }
        }
        if (!missing.empty()) {
            sha.clear();
        }
        pending = std::move(missing);
    }
    co_return results;
}

inline std::string jsonKeySet(const std::vector<std::string>& keys) {
    std::string result = "{";
    bool first = true;
    for (const auto& key : keys) {
        if (!first) {
            result.push_back(',');
        }
        first = false;
        result += service::utils::jsonQuoted(key);
        result += ":true";
    }
    result.push_back('}');
    return result;
}

inline std::string stateJson(std::string_view state, std::string_view reason, std::string_view lastReport, std::string_view onlineUntil, std::string_view updatedAt) {
    std::string result = "{\"state\":" + service::utils::jsonQuoted(state) +
        ",\"reason\":" + service::utils::jsonQuoted(reason) + ",\"lastReportAt\":";
    result += lastReport.empty() ? "null" : std::string(lastReport);
    result += ",\"onlineUntil\":";
    result += onlineUntil.empty() ? "null" : std::string(onlineUntil);
    result += ",\"updatedAt\":";
    result += updatedAt.empty() ? "null" : std::string(updatedAt);
    result.push_back('}');
    return result;
}

template <typename Pipeline>
ruvia::task<bool> executeProjectionPipeline(Pipeline pipeline, std::string_view operation) {
    const auto replies = co_await std::move(pipeline).exec();
    service::utils::redis::requirePipelineSuccess(operation, replies);
    co_return true;
}

template <typename Redis>
ruvia::task<void> initializeDevice(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view deviceId, std::string_view deviceCode) {
    const auto now = std::to_string(service::message::utcNowMilliseconds());
    const std::vector<message::StreamField> runtimeFields{
        { "device_id", std::string(deviceId) },
        { "device_code", std::string(deviceCode) },
        { "state", "offline" },
        { "state_reason", "no_connection" },
        { "updated_at_ms", now }
    };
    co_await service::utils::redis::setHash(redis, service::message::telemetry::runtimeKey(deviceId), runtimeFields);
    const std::vector<message::StreamField> latestFields{
        { "_device_id", std::string(deviceId) },
        { "_device_code", std::string(deviceCode) },
        { "_state", stateJson("offline", "no_connection", {}, {}, now) },
        { "_updated_at_ms", now }
    };
    co_await service::utils::redis::setHash(redis, service::message::telemetry::latestKey(deviceId), latestFields);
    const std::string ids[]{ std::string(deviceId) };
    co_await publishRealtimeChange(redis, scope, ids);
}

template <typename Redis>
ruvia::task<void> eraseDevice(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view deviceId) {
    const auto connection = service::message::collector::connectionKey(deviceId);
    const auto connectionDeadlines = persistence::DeviceConnectionDeadline::key();
    const std::array<std::string_view, 2> keys{ connection, connectionDeadlines };
    const std::array<std::string_view, 1> arguments{ deviceId };
    const auto reply = co_await redis.eval(
        persistence::DeviceConnectionDeadline::eraseScript,
        keys,
        arguments
    );
    if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() != 1) {
        service::utils::redis::throwValue("erase device connection deadline", reply);
    }
    (void)co_await redis.del(service::message::telemetry::runtimeKey(deviceId));
    (void)co_await redis.del(service::message::telemetry::latestKey(deviceId));
    const std::vector<std::string> zremArguments{ "ZREM", onlineDeadlinesKey(), std::string(deviceId) };
    (void)co_await redis.command(std::vector<std::string_view>(zremArguments.begin(), zremArguments.end()));
    const std::string ids[]{ std::string(deviceId) };
    co_await publishRealtimeChange(redis, scope, ids);
}

template <typename Redis>
ruvia::task<void> signalFreshness(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view instance) {
    co_await service::messaging::stream::wakeWorker(
        redis,
        scope,
        std::nullopt,
        service::message::WorkerStreamTask::Freshness,
        instance
    );
}

// Applies one parsed message to the device's latest/runtime hashes.
// KEYS: online deadlines, freshness wake stream, wake input channel. ARGV: device id, code,
// protocol, observed at, updated at, source, online window, values JSON.
// Returns 1 when the device's realtime view changed, else 0; the caller
// publishes one device.realtime change for the whole batch.
inline constexpr std::string_view kUpdateLatestScript = R"lua(
local function number_or(value, fallback)
  local number = tonumber(value)
  if number == nil then return fallback end
  return number
end
local function point_value(value, data_type)
  if data_type == 'BOOL' then
    if value == true or value == 1 or value == '1' or value == 'true' then return '1' end
    if value == false or value == 0 or value == '0' or value == 'false' then return '0' end
  end
  return tostring(value)
end
local payload = cjson.decode(ARGV[8])
local runtime_key = 'iot:v2:runtime:device:' .. ARGV[1]
local latest_key = 'iot:v2:device:' .. ARGV[1] .. ':latest'
if redis.call('HGET', runtime_key, 'device_id') ~= ARGV[1] then
  return 0
end
local configured_ids = {}
local has_configured_ids = false
local configured_json = redis.call('HGET', latest_key, '_element_ids')
if configured_json ~= false and configured_json ~= nil and configured_json ~= '' then
  local ok, decoded = pcall(cjson.decode, configured_json)
  if ok and type(decoded) == 'table' then
    configured_ids = decoded
    has_configured_ids = true
  end
end
local observed_at = number_or(ARGV[4], 0)
local online_until = observed_at + number_or(ARGV[7], 300000)
local now = number_or(ARGV[5], observed_at)
local current_report = number_or(redis.call('HGET', runtime_key, 'last_report_at_ms'), -1)
if ARGV[6] ~= 'derived' and observed_at >= current_report then
  local deadlines_key = KEYS[1]
  local earliest = redis.call('ZRANGE', deadlines_key, 0, 0, 'WITHSCORES')
  local wake = #earliest == 0 or online_until < number_or(earliest[2], online_until + 1)
  local state = 'online'
  local reason = ''
  if online_until < now then
    state = 'offline'
    reason = 'data_stale'
  end
  local state_json = cjson.encode({
    state = state,
    reason = reason,
    lastReportAt = observed_at,
    onlineUntil = online_until,
    updatedAt = now
  })
  redis.call('HSET', runtime_key,
    'device_id', ARGV[1], 'device_code', ARGV[2],
    'last_report_at_ms', ARGV[4], 'online_until_ms', tostring(online_until),
    'state', state, 'state_reason', reason, 'updated_at_ms', ARGV[5])
  redis.call('HSET', latest_key,
    '_device_id', ARGV[1], '_device_code', ARGV[2],
    '_state', state_json, '_updated_at_ms', ARGV[5])
  redis.call('ZADD', deadlines_key, online_until, ARGV[1])
  if wake then
    local id = redis.call('XADD', KEYS[2],
                          'MAXLEN', '~', '100000', '*', 'task', 'freshness')
    redis.call('PUBLISH', KEYS[3], id)
  end
end
local count = 0
local touched = false
for element_id, point in pairs(payload.values or {}) do
  if not (has_configured_ids and configured_ids[element_id] == nil) then
    local value = '-'
    local existing = redis.call('HGET', latest_key, element_id)
    local previous = {}
    if existing ~= false and existing ~= nil and existing ~= '' then
      local ok, decoded = pcall(cjson.decode, existing)
      if ok and type(decoded) == 'table' then previous = decoded end
    end
    local data_type = tostring(point.dataType or previous.dataType or '')
    if point.derived == true and previous.dataType ~= nil and previous.dataType ~= '' then
      data_type = tostring(previous.dataType)
    end
    if point.value ~= nil and point.value ~= cjson.null then
      if point.derived == true and data_type ~= 'BOOL' and type(point.value_text) == 'string' then
        value = point.value_text
      else
        value = point_value(point.value, data_type)
      end
    end
    local current = number_or(previous.observedAt, -1)
    if observed_at >= current then
      local elementName = tostring(point.name or previous.name or element_id)
      local unit = tostring(point.unit or previous.unit or '')
      local scale = previous.scale
      local decimals = previous.decimals
      local group = tostring(previous.group or '')
      local encode = tostring(previous.encode or '')
      local sort = number_or(previous.sort, 0)
      local document = cjson.encode({
        id = element_id,
        name = elementName,
        value = value,
        dataType = data_type,
        unit = unit,
        access = previous.access == 'rw' and 'rw' or 'ro',
        visible = point.visible ~= false and previous.visible ~= false,
        quality = point.quality or 'good',
        scale = scale,
        decimals = decimals,
        group = group,
        encode = encode,
        sort = sort,
        protocol = ARGV[3],
        observedAt = observed_at,
        updatedAt = number_or(ARGV[5], observed_at),
        source = ARGV[6]
      })
      redis.call('HSET', latest_key, element_id, document)
      count = count + 1
      touched = true
    end
  end
end
if observed_at >= current_report then touched = true end
if touched then return 1 end
return 0
)lua";

template <typename Redis>
ruvia::task<void> update(const Redis& redis, const service::message::RedisChannelScope& scope, const std::vector<service::message::ParsedDeviceMessage>& messages, std::string_view instance) {
    if (messages.empty()) {
        co_return;
    }
    thread_local std::string sha;
    const auto deadlinesKey = onlineDeadlinesKey();
    const auto wakeStream = service::message::workerWakeStream(std::nullopt, instance);
    const auto inputChannel = service::message::consumer::inputChannel(scope, wakeStream);
    std::vector<std::vector<std::string>> calls;
    calls.reserve(messages.size());
    for (const auto& parsed : messages) {
        calls.push_back({ deadlinesKey, wakeStream, inputChannel, parsed.deviceId, parsed.deviceCode, parsed.protocol, std::to_string(parsed.observedAtMs), std::to_string(service::message::utcNowMilliseconds()), parsed.source, std::to_string(parsed.onlineWindowMs), parsed.valuesJson });
    }
    const auto touched = co_await evalBatch(redis, kUpdateLatestScript, sha, 3, calls, "device latest update");
    std::set<std::string, std::less<>> deviceIds;
    for (std::size_t index = 0; index < messages.size(); ++index) {
        if (touched[index] == 1) {
            deviceIds.emplace(messages[index].deviceId);
        }
    }
    if (deviceIds.empty()) {
        co_return;
    }
    const std::vector<std::string> ids(deviceIds.begin(), deviceIds.end());
    co_await publishRealtimeChange(redis, scope, ids);
}

template <typename Redis>
ruvia::task<std::int64_t> deadlineTimeMilliseconds(const Redis& redis) {
    const std::vector<std::string> clockArguments{ "TIME" };
    const auto clock = co_await redis.command(std::vector<std::string_view>(clockArguments.begin(), clockArguments.end()));
    if (clock.kind() != ruvia::redis_value::kind_type::array ||
        clock.array().size() != 2 ||
        clock.array()[0].kind() != ruvia::redis_value::kind_type::string ||
        clock.array()[1].kind() != ruvia::redis_value::kind_type::string) {
        service::utils::redis::throwValue("read device deadline clock", clock);
    }
    const auto seconds = service::utils::parseInt64(
        std::optional<std::string_view>{ clock.array()[0].string() }
    );
    const auto microseconds = service::utils::parseInt64(
        std::optional<std::string_view>{ clock.array()[1].string() }
    );
    if (!seconds || !microseconds || *seconds < 0 || *microseconds < 0 ||
        *microseconds >= 1000000 ||
        *seconds > (std::numeric_limits<std::int64_t>::max() - 999) / 1000) {
        throw std::runtime_error("invalid device deadline clock");
    }
    co_return *seconds * 1000 + *microseconds / 1000;
}

// Claims one due online deadline (the atomic ZREM) and marks the device stale.
// KEYS: online deadlines. ARGV: device id, now (ms). Returns 1 when the
// device turned offline; a renewed deadline is re-armed and returns 0.
inline constexpr std::string_view kExpireStaleScript = R"lua(
local function number_or(value, fallback)
  local number = tonumber(value)
  if number == nil then return fallback end
  return number
end
local runtime_key = 'iot:v2:runtime:device:' .. ARGV[1]
local latest_key = 'iot:v2:device:' .. ARGV[1] .. ':latest'
local now = tonumber(ARGV[2])
if redis.call('ZREM', KEYS[1], ARGV[1]) ~= 1 then return 0 end
local expected = tonumber(redis.call('HGET', runtime_key, 'online_until_ms') or '-1')
if expected <= now then
  local state_json = cjson.encode({
    state = 'offline',
    reason = 'data_stale',
    lastReportAt = number_or(redis.call('HGET', runtime_key, 'last_report_at_ms'), 0),
    onlineUntil = expected,
    updatedAt = now
  })
  redis.call('HSET', runtime_key, 'state', 'offline', 'state_reason', 'data_stale',
             'updated_at_ms', ARGV[2])
  redis.call('HSET', latest_key, '_state', state_json, '_updated_at_ms', ARGV[2])
  return 1
end
redis.call('ZADD', KEYS[1], expected, ARGV[1])
return 0
)lua";

template <typename Redis>
ruvia::task<void> expireStaleForKey(const Redis& redis, const service::message::RedisChannelScope& scope, std::string deadlineKey) {
    const auto now = std::to_string(co_await deadlineTimeMilliseconds(redis));
    const std::vector<std::string> dueArguments{ "ZRANGEBYSCORE", deadlineKey, "-inf", now, "LIMIT", "0", "1000" };
    const auto due = co_await redis.command(std::vector<std::string_view>(dueArguments.begin(), dueArguments.end()));
    if (due.kind() != ruvia::redis_value::kind_type::array) {
        service::utils::redis::throwValue("read device online deadlines", due);
    }
    std::vector<std::vector<std::string>> calls;
    calls.reserve(due.array().size());
    for (const auto& code : due.array()) {
        if (code.kind() == ruvia::redis_value::kind_type::string) {
            calls.push_back({ deadlineKey, std::string(code.string()), now });
        }
    }
    if (calls.empty()) {
        co_return;
    }
    thread_local std::string sha;
    const auto expired = co_await evalBatch(redis, kExpireStaleScript, sha, 1, calls, "expire device online deadline");
    std::vector<std::string> ids;
    for (std::size_t index = 0; index < calls.size(); ++index) {
        if (expired[index] == 1) {
            ids.push_back(calls[index][1]);
        }
    }
    if (!ids.empty()) {
        co_await publishRealtimeChange(redis, scope, ids);
    }
}

template <typename Redis>
ruvia::task<void> expireStale(const Redis& redis, const service::message::RedisChannelScope& scope) {
    co_await expireStaleForKey(redis, scope, onlineDeadlinesKey());
}

template <typename Redis>
ruvia::task<void> expireConnections(const Redis& redis, const service::message::RedisChannelScope& scope) {
    const auto deadlines = persistence::DeviceConnectionDeadline::key();
    const auto channel = service::message::live::channel(scope, service::message::live::topic::kDeviceState);
    const std::array<std::string_view, 2> keys{
        deadlines,
        channel
    };
    const std::array<std::string_view, 1> arguments{
        service::message::collector::kConnectionPrefix
    };
    const auto reply = co_await redis.eval(
        persistence::DeviceConnectionDeadline::expireScript,
        keys,
        arguments
    );
    if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() < 0) {
        service::utils::redis::throwValue("expire device connection deadlines", reply);
    }
}

template <typename Redis>
ruvia::task<std::optional<std::int64_t>> nextDeadlineForKey(
    const Redis& redis,
    std::string deadlineKey
) {
    const std::vector<std::string> replyArguments{ "ZRANGE", deadlineKey, "0", "0", "WITHSCORES" };
    const auto reply = co_await redis.command(std::vector<std::string_view>(replyArguments.begin(), replyArguments.end()));
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        service::utils::redis::throwValue("read next device online deadline", reply);
    }
    if (reply.array().empty()) {
        co_return std::nullopt;
    }
    if (reply.array().size() != 2 ||
        reply.array()[1].kind() != ruvia::redis_value::kind_type::string) {
        service::utils::redis::throwValue("parse next device online deadline", reply);
    }
    const auto score = service::utils::parseInt64(
        std::optional<std::string_view>{ reply.array()[1].string() }
    );
    if (!score) {
        throw std::runtime_error("invalid device online deadline score");
    }
    co_return *score;
}

template <typename Redis>
ruvia::task<std::optional<std::int64_t>> nextDeadline(const Redis& redis) {
    const auto online = co_await nextDeadlineForKey(redis, onlineDeadlinesKey());
    const auto connection = co_await nextDeadlineForKey(
        redis,
        persistence::DeviceConnectionDeadline::key()
    );
    if (!online) {
        co_return connection;
    }
    if (!connection) {
        co_return online;
    }
    co_return std::min(*online, *connection);
}

inline std::optional<std::chrono::milliseconds>
deadlineWait(std::int64_t now, std::optional<std::int64_t> deadline) {
    if (!deadline.has_value()) {
        return std::nullopt;
    }
    if (*deadline <= now) {
        return std::chrono::milliseconds::zero();
    }
    return std::chrono::milliseconds(*deadline - now);
}

enum class ProjectionScope { Device,
                             Protocol };

template <typename Context>
ruvia::task<void> project(Context& context, ProjectionScope scope, const std::vector<std::string>& ids, bool resetRuntime, bool preserveExisting = false, bool notify = true) {
    if (ids.empty()) {
        co_return;
    }
    using Op = ruvia::db_binary_operator;
    using Type = ruvia::db_data_type;
    const auto selected = [&](ruvia::db_query& query) {
        std::vector<ruvia::db_expr> values;
        values.reserve(ids.size());
        for (const auto& id : ids) {
            values.push_back((ruvia::db_expr::value(id)).cast(Type::uuid));
        }
        using Device = service::configuration::persistence::DeviceEntity;
        const auto match = ruvia::db_expr::binary(
            ruvia::db_expr::column(scope == ProjectionScope::Device ? Device::column<"id">().name() : Device::column<"protocol_config_id">().name(), "d"),
            Op::in,
            ruvia::db_expr::list(values)
        );
        if (scope == ProjectionScope::Device) {
            return match;
        }
        using Source = service::configuration::persistence::ExternalIoSourceEntity;
        ruvia::db_query sources;
        std::vector<ruvia::db_expr> sourceIds;
        sourceIds.reserve(ids.size());
        for (const auto& id : ids) {
            sourceIds.push_back((ruvia::db_expr::value(id)).cast(Type::uuid));
        }
        sources.select(Source::column<"device_id">("s").to_expr())
            .from(Source::table_name(), "s")
            .where(ruvia::db_predicate((ruvia::db_expr::binary(Source::column<"protocol_config_id">("s").to_expr(), Op::in, ruvia::db_expr::list(sourceIds))).owned()));
        return ruvia::db_expr::binary(match, Op::or_, ruvia::db_expr::binary(Device::column<"id">("d").to_expr(), Op::in, ruvia::db_expr::subquery(sources)));
    };
    const auto redis = context.redis();
    const auto nowMs = service::message::utcNowMilliseconds();
    const auto now = std::to_string(nowMs);
    ruvia::db_query deviceQuery;
    const auto timeout = ruvia::db_expr::binary(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"protocol_params">().name(), "d"), Op::json_get_text, ruvia::db_expr::value("online_timeout"));
    const auto parsedTimeout = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::coalesce({ timeout, ruvia::db_expr::value("") }), Op::regex, ruvia::db_expr::value("^-?[0-9]{1,18}$")), (timeout).cast(Type::big_int) } });
    auto deviceQueryBuilder = context.db().template repository<service::configuration::persistence::DeviceEntity>().query_builder("d");
    deviceQueryBuilder.select({ { "id", (ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name(), "d")).cast(Type::text) }, { "protocol_params", ruvia::db_expr::binary(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"protocol_params">().name(), "d"), Op::json_get_text, ruvia::db_expr::value("device_code")) }, { "value2", ruvia::db_expr::binary(ruvia::db_expr::coalesce({ parsedTimeout, ruvia::db_expr::value(300) }), Op::multiply, ruvia::db_expr::value(1000)) } }).and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"deleted_at">().name(), "d"))).owned())).and_where(ruvia::db_predicate((selected(deviceQuery)).owned())).add_order_by(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name(), "d"));
    const auto devices = co_await deviceQueryBuilder.get_raw_many();
    if (devices.empty()) {
        co_return;
    }

    std::set<std::string, std::less<>> recoveryDeviceIds;
    std::map<std::string, std::string, std::less<>> preservedDeadlines;
    if (preserveExisting) {
        auto existencePipeline = redis.pipeline();
        std::vector<std::vector<std::string>> existenceCommands;
        existenceCommands.reserve(devices.size() * 2);
        for (const auto& row : devices) {
            existenceCommands.push_back(
                { "HMGET", service::message::telemetry::latestKey(row[0].value().value_or(std::string_view{})), "_device_id", "_element_ids" }
            );
            std::vector<std::string_view> views(existenceCommands.back().begin(), existenceCommands.back().end());
            existencePipeline.command(views);
            existenceCommands.push_back(
                { "HMGET", service::message::telemetry::runtimeKey(row[0].value().value_or(std::string_view{})), "device_id", "online_until_ms" }
            );
            std::vector<std::string_view> runtimeViews(existenceCommands.back().begin(), existenceCommands.back().end());
            existencePipeline.command(runtimeViews);
        }
        const auto replies = co_await std::move(existencePipeline).exec();
        for (std::size_t index = 0; index < devices.size(); ++index) {
            const auto& row = devices[index];
            const auto latestIndex = index * 2;
            const auto runtimeIndex = latestIndex + 1;
            const bool matches =
                runtimeIndex < replies.size() &&
                replies[latestIndex].kind() == ruvia::redis_value::kind_type::array &&
                replies[latestIndex].array().size() == 2 &&
                replies[latestIndex].array()[0].kind() == ruvia::redis_value::kind_type::string &&
                replies[latestIndex].array()[0].string() == row[0].value().value_or(std::string_view{}) &&
                replies[latestIndex].array()[1].kind() == ruvia::redis_value::kind_type::string &&
                !replies[latestIndex].array()[1].string().empty() &&
                replies[runtimeIndex].kind() == ruvia::redis_value::kind_type::array &&
                replies[runtimeIndex].array().size() == 2 &&
                replies[runtimeIndex].array()[0].kind() == ruvia::redis_value::kind_type::string &&
                replies[runtimeIndex].array()[0].string() == row[0].value().value_or(std::string_view{});
            if (!matches) {
                recoveryDeviceIds.emplace(row[0].value().value_or(std::string_view{}));
            } else if (replies[runtimeIndex].array()[1].kind() == ruvia::redis_value::kind_type::string) {
                const auto deadline = service::utils::parseInt64(
                    std::optional<std::string_view>{ replies[runtimeIndex].array()[1].string() }
                );
                if (deadline) {
                    preservedDeadlines.insert_or_assign(std::string(row[0].value().value_or(std::string_view{})), std::to_string(*deadline));
                } else {
                    recoveryDeviceIds.emplace(row[0].value().value_or(std::string_view{}));
                }
            }
        }
    } else {
        for (const auto& row : devices) {
            recoveryDeviceIds.emplace(row[0].value().value_or(std::string_view{}));
        }
    }

    auto metaPipeline = redis.pipeline();
    std::vector<std::vector<std::string>> metaCommands;
    metaCommands.reserve(devices.size() * 6);
    std::map<std::string, std::int64_t, std::less<>> onlineWindows;
    std::map<std::string, std::vector<std::string>, std::less<>> elementIds;
    for (const auto& row : devices) {
        const std::string deviceId(row[0].value().value_or(std::string_view{}));
        const std::string deviceCode(row[1].value().value_or(std::string_view{}));
        onlineWindows.insert_or_assign(
            deviceId,
            service::utils::parseInt64(std::optional<std::string_view>{ row[2].value().value_or(std::string_view{}) })
                .value_or(300000)
        );
        elementIds.insert_or_assign(deviceId, std::vector<std::string>{});
        if (recoveryDeviceIds.contains(deviceId)) {
            metaCommands.push_back({ "DEL", service::message::telemetry::latestKey(deviceId) });
            std::vector<std::string_view> views(metaCommands.back().begin(), metaCommands.back().end());
            metaPipeline.command(views);
            metaCommands.push_back({ "DEL", service::message::telemetry::runtimeKey(deviceId) });
            std::vector<std::string_view> runtimeViews(metaCommands.back().begin(), metaCommands.back().end());
            metaPipeline.command(runtimeViews);
        }
        metaCommands.push_back({ "HSET", service::message::telemetry::latestKey(deviceId), "_device_id", deviceId, "_device_code", deviceCode, "_updated_at_ms", now });
        {
            std::vector<std::string_view> views(metaCommands.back().begin(), metaCommands.back().end());
            metaPipeline.command(views);
        }
        metaCommands.push_back({ "HSETNX", service::message::telemetry::latestKey(deviceId), "_state", stateJson("offline", "no_data", {}, {}, now) });
        {
            std::vector<std::string_view> views(metaCommands.back().begin(), metaCommands.back().end());
            metaPipeline.command(views);
        }
        metaCommands.push_back({ "HSET", service::message::telemetry::runtimeKey(deviceId), "device_id", deviceId, "device_code", deviceCode, "updated_at_ms", now });
        if (resetRuntime || recoveryDeviceIds.contains(deviceId)) {
            metaCommands.back().push_back("state");
            metaCommands.back().push_back("offline");
            metaCommands.back().push_back("state_reason");
            metaCommands.back().push_back(recoveryDeviceIds.contains(deviceId) ? "no_data" : "startup");
        }
        {
            std::vector<std::string_view> views(metaCommands.back().begin(), metaCommands.back().end());
            metaPipeline.command(views);
        }
        if (recoveryDeviceIds.contains(deviceId)) {
            metaCommands.push_back(
                { "ZREM", onlineDeadlinesKey(), deviceId }
            );
            std::vector<std::string_view> views(metaCommands.back().begin(), metaCommands.back().end());
            metaPipeline.command(views);
        } else if (preservedDeadlines.contains(deviceId)) {
            metaCommands.push_back({ "ZADD", onlineDeadlinesKey(), preservedDeadlines.at(deviceId), deviceId });
            std::vector<std::string_view> views(metaCommands.back().begin(), metaCommands.back().end());
            metaPipeline.command(views);
        }
    }
    co_await executeProjectionPipeline(std::move(metaPipeline), "project latest metadata");

    // Display order is metadata only: native arrays retain their acquisition order.
    const auto pointPosition = [](const ruvia::db_expr& config, const ruvia::db_expr& id) {
        ruvia::db_query positions;
        const std::array<ruvia::db_source_column, 2> columns{ { { .name_ = "id" }, { .name_ = "position" } } };
        const auto order = ruvia::db_expr::binary(config, Op::json_get, ruvia::db_expr::value("pointOrder"));
        const auto array = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { order }), Op::equal, ruvia::db_expr::value("array")), order } }, (ruvia::db_expr::value("[]")).cast(Type::jsonb));
        positions.select({ ruvia::db_expr::call("min", { ruvia::db_expr::column("position", "display_order") }) })
            .from_function(ruvia::db_expr::call("jsonb_array_elements_text", { array }), "display_order", { .with_ordinality_ = true, .columns_ = columns })
            .where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column("id", "display_order"), Op::equal, id)).owned()));
        return ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(positions), (ruvia::db_expr::value(2147483647)).cast(Type::big_int) });
    };
    const auto configuredProtocol = [&](std::string_view protocol, std::string_view arrayKey, int order) {
        ruvia::db_query query;
        query.from(service::configuration::persistence::DeviceEntity::table_name(), "d")
            .join(ruvia::db_join_type::inner, service::configuration::persistence::DeviceModelEntity::table_name(), ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(service::configuration::persistence::DeviceModelEntity::column<"device_id">().name(), "p"), Op::equal, ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name(), "d"))).owned()), "p")
            .and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(service::configuration::persistence::DeviceModelEntity::column<"protocol">().name(), "p"), Op::equal, ruvia::db_expr::value(protocol))).owned()))
            .and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"deleted_at">().name(), "d"))).owned()))
            .and_where(selected(query));
        const auto entries = ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::db_expr::binary(ruvia::db_expr::column(service::configuration::persistence::DeviceModelEntity::column<"config">().name(), "p"), Op::json_get, ruvia::db_expr::value(arrayKey)), (ruvia::db_expr::value("[]")).cast(Type::jsonb) }) });
        std::vector<ruvia::db_selection> columns{ ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name(), "d"),
                                                  ruvia::db_expr::binary(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"protocol_params">().name(), "d"), Op::json_get_text, ruvia::db_expr::value("device_code")),
                                                  ruvia::db_expr::column(service::configuration::persistence::DeviceModelEntity::column<"protocol">().name(), "p"),
                                                  ruvia::db_expr::column("element"),
                                                  (ruvia::db_expr::value(order)).cast(Type::integer) };
        if (protocol == "SL651" && arrayKey == "funcs") {

            const std::array<ruvia::db_source_column, 2> sourceColumns1{ { { .name_ = "function" }, { .name_ = "function_position" } } };
            query.join_function(ruvia::db_join_type::cross, entries, {}, "functions", { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns1 });
            const auto fieldArray = [&](std::string_view key) {
                return ruvia::db_expr::coalesce({ ruvia::db_expr::binary(ruvia::db_expr::column("function"), Op::json_get, ruvia::db_expr::value(key)), (ruvia::db_expr::value("[]")).cast(Type::jsonb) });
            };

            const std::array<ruvia::db_source_column, 2> sourceColumns2{ { { .name_ = "element" }, { .name_ = "element_position" } } };
            query.join_function(ruvia::db_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::binary(fieldArray("elements"), Op::json_concat, fieldArray("responseElements")) }), {}, "elements", { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns2 });
            columns.push_back(ruvia::db_expr::column("function_position"));
            columns.push_back(ruvia::db_expr::column("element_position"));
        } else {

            const std::array<ruvia::db_source_column, 2> sourceColumns3{ { { .name_ = "element" }, { .name_ = "position" } } };
            query.join_function(ruvia::db_join_type::cross, entries, {}, "entry", { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns3 });
            columns.push_back(ruvia::db_expr::column("position"));
            columns.push_back((ruvia::db_expr::value(0)).cast(Type::big_int));
        }
        const auto element = ruvia::db_expr::column("element");
        const auto configuration = ruvia::db_expr::column(service::configuration::persistence::DeviceModelEntity::column<"config">().name(), "p");
        const auto visibility = ruvia::db_expr::binary(ruvia::db_expr::binary(configuration, Op::json_get, ruvia::db_expr::value("pointVisibility")), Op::json_get, ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("id")));
        auto writable = ruvia::db_expr::value(false);
        if (arrayKey != "derivedPoints") {
            if (protocol == "SL651") {
                const auto inputCount = ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::db_expr::binary(ruvia::db_expr::column("function"), Op::json_get, ruvia::db_expr::value("elements")), (ruvia::db_expr::value("[]")).cast(Type::jsonb) }) });
                writable = ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column("function"), Op::json_get_text, ruvia::db_expr::value("dir")), Op::equal, ruvia::db_expr::value("DOWN")), Op::and_, ruvia::db_expr::binary(ruvia::db_expr::column("element_position"), Op::less_equal, inputCount));
                writable = ruvia::db_expr::binary(writable, Op::and_, ruvia::db_expr::binary(ruvia::db_expr::coalesce({ ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("encode")), ruvia::db_expr::value("") }), Op::not_equal, ruvia::db_expr::value("JPEG")));
            } else {
                writable = ruvia::db_expr::binary(ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("writable")), ruvia::db_expr::value("false") }) }), Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("true"), ruvia::db_expr::value("t"), ruvia::db_expr::value("1") }));
            }
        }
        if (arrayKey == "derivedPoints") {
            const auto type = ruvia::db_expr::coalesce({ ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("dataType")), ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("valueType")), Op::equal, ruvia::db_expr::value("boolean")), ruvia::db_expr::value("BOOL") } }, ruvia::db_expr::value("FLOAT64")) });
            columns[3] = ruvia::db_expr::binary(element, Op::json_concat, ruvia::db_expr::call("jsonb_build_object", { (ruvia::db_expr::value("dataType")).cast(Type::text), type }));
        }
        columns[3] = ruvia::db_expr::binary(columns[3].expression_, Op::json_concat, ruvia::db_expr::call("jsonb_build_object", { (ruvia::db_expr::value("visible")).cast(Type::text), ruvia::db_expr::coalesce({ visibility, ruvia::db_expr::binary(element, Op::json_get, ruvia::db_expr::value("visible")), (ruvia::db_expr::value("true")).cast(Type::jsonb) }), (ruvia::db_expr::value("access")).cast(Type::text), ruvia::db_expr::case_when({ { writable, ruvia::db_expr::value("rw") } }, ruvia::db_expr::value("ro")) }));
        const auto rowId = ruvia::db_expr::binary(protocol == "SL651" && arrayKey == "funcs" ? ruvia::db_expr::column("function") : element, Op::json_get_text, ruvia::db_expr::value("id"));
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
        using Device = service::configuration::persistence::DeviceEntity;
        using Source = service::configuration::persistence::ExternalIoSourceEntity;
        using Binding = service::configuration::persistence::ExternalIoBindingEntity;
        using Model = service::configuration::persistence::ProtocolConfigEntity;
        ruvia::db_query query;
        query.from(Device::table_name(), "d")
            .join(ruvia::db_join_type::inner, Source::table_name(), ruvia::db_predicate((ruvia::db_expr::binary(Source::column<"device_id">("s").to_expr(), Op::equal, Device::column<"id">("d").to_expr())).owned()), "s")
            .and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, Device::column<"deleted_at">("d").to_expr())).owned()))
            .and_where(selected(query));
        auto config = Source::column<"derived_config">("s").to_expr();
        if (sourceKind != 2) {
            query.join(ruvia::db_join_type::inner, Model::table_name(), ruvia::db_predicate((ruvia::db_expr::binary(Model::column<"id">("p").to_expr(), Op::equal, Source::column<"protocol_config_id">("s").to_expr())).owned()), "p");
            config = Model::column<"config">("p").to_expr();
        }
        const auto entries = ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::db_expr::binary(config, Op::json_get, ruvia::db_expr::value(derived ? "derivedPoints" : "points")), (ruvia::db_expr::value("[]")).cast(Type::jsonb) }) });
        const std::array<ruvia::db_source_column, 2> entryColumns{ { { .name_ = "element" }, { .name_ = "position" } } };
        query.join_function(ruvia::db_join_type::cross, entries, {}, "entry", { .lateral_ = true, .with_ordinality_ = true, .columns_ = entryColumns });
        const auto element = ruvia::db_expr::column("element", "entry");
        const auto elementId = ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("id"));
        auto writable = ruvia::db_expr::value(false);
        if (!derived) {
            query.join(ruvia::db_join_type::inner, Binding::table_name(), ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::binary(Binding::column<"device_id">("b").to_expr(), Op::equal, Source::column<"device_id">("s").to_expr()), Op::and_, ruvia::db_expr::binary((Binding::column<"point_id">("b").to_expr()).cast(Type::text), Op::equal, elementId))).owned()), "b");
            writable = ruvia::db_expr::binary(Binding::column<"kind">("b").to_expr(), Op::equal, ruvia::db_expr::value("DO"));
        }
        const auto kind = ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("kind"));
        const auto currentUnit = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("unit")), ruvia::db_expr::value("")), ruvia::db_expr::value("uA") });
        const auto currentType = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(currentUnit, Op::equal, ruvia::db_expr::value("mA")), ruvia::db_expr::value("DOUBLE") } }, ruvia::db_expr::value("INT64"));
        const auto metadata = ruvia::db_expr::call("jsonb_build_object", { (ruvia::db_expr::value("visible")).cast(Type::text), ruvia::db_expr::coalesce({ ruvia::db_expr::binary(element, Op::json_get, ruvia::db_expr::value("visible")), (ruvia::db_expr::value("true")).cast(Type::jsonb) }), (ruvia::db_expr::value("access")).cast(Type::text), ruvia::db_expr::case_when({ { writable, ruvia::db_expr::value("rw") } }, ruvia::db_expr::value("ro")), (ruvia::db_expr::value("unit")).cast(Type::text), derived ? ruvia::db_expr::coalesce({ ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("unit")), ruvia::db_expr::value("") }) : ruvia::db_expr::case_when({ { ruvia::db_expr::binary(kind, Op::equal, ruvia::db_expr::value("AI")), currentUnit } }, ruvia::db_expr::value("")), (ruvia::db_expr::value("dataType")).cast(Type::text), derived ? ruvia::db_expr::coalesce({ ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("dataType")), ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::binary(element, Op::json_get_text, ruvia::db_expr::value("valueType")), Op::equal, ruvia::db_expr::value("boolean")), ruvia::db_expr::value("BOOL") } }, ruvia::db_expr::value("FLOAT64")) }) : ruvia::db_expr::case_when({ { ruvia::db_expr::binary(kind, Op::equal, ruvia::db_expr::value("AI")), currentType } }, ruvia::db_expr::value("BOOL")) });
        query.select({ Device::column<"id">("d").to_expr(), ruvia::db_expr::binary(Device::column<"protocol_params">("d").to_expr(), Op::json_get_text, ruvia::db_expr::value("device_code")), (ruvia::db_expr::value("ExternalIO")).cast(Type::text), ruvia::db_expr::binary(element, Op::json_concat, metadata), (ruvia::db_expr::value(6 + sourceKind)).cast(Type::integer), ruvia::db_expr::column("position", "entry"), (ruvia::db_expr::value(0)).cast(Type::big_int), (ruvia::db_expr::value(sourceKind == 2 ? 8 : 6)).cast(Type::integer), pointPosition(config, elementId) });
        return query;
    };
    configured.combine(ruvia::db_set_operation::union_all, configuredExternalIo(0))
        .combine(ruvia::db_set_operation::union_all, configuredExternalIo(1))
        .combine(ruvia::db_set_operation::union_all, configuredExternalIo(2));
    ruvia::db_query numbered;

    const std::array<ruvia::db_expr, 1> windowPartition4{ { ruvia::db_expr::column("device_id", "configured") } };
    const std::array<ruvia::db_order_term, 5> windowOrder5{ { { ruvia::db_expr::column("source_order", "configured") }, { ruvia::db_expr::column("point_order", "configured") }, { ruvia::db_expr::column("protocol_order", "configured") }, { ruvia::db_expr::column("function_order", "configured") }, { ruvia::db_expr::column("element_order", "configured") } } };
    const ruvia::db_window_options order{
        .partition_by_ = windowPartition4,
        .order_by_ = windowOrder5
    };
    numbered.select({ ruvia::db_expr::star("configured"), (ruvia::db_expr::binary((ruvia::db_expr::call("row_number")).over(order), Op::subtract, ruvia::db_expr::value(1))).as("sort_order") }).from("configured");
    ruvia::db_query points;
    const auto elementText = [&](std::string_view key) {
        return ruvia::db_expr::binary(ruvia::db_expr::column("element", "numbered"), Op::json_get_text, ruvia::db_expr::value(key));
    };
    const auto defaultText = [&](std::string_view key, std::string_view fallback) {
        return ruvia::db_expr::coalesce({ elementText(key), ruvia::db_expr::value(fallback) });
    };
    const auto pointValue = ruvia::db_expr::binary(ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">().name(), "point"), Op::json_get_text, ruvia::db_expr::value("value"));
    const auto displayValue = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { ruvia::db_expr::binary(ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">().name(), "point"), Op::json_get, ruvia::db_expr::value("value")) }), Op::equal, ruvia::db_expr::value("boolean")), ruvia::db_expr::case_when({ { (pointValue).cast(Type::boolean), ruvia::db_expr::value("1") } }, ruvia::db_expr::value("0")) } }, ruvia::db_expr::coalesce({ pointValue, ruvia::db_expr::value("-") }));
    const auto observedAt = (ruvia::db_expr::binary((ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"observed_at">().name(), "point")).extract(ruvia::db_date_part::epoch), Op::multiply, ruvia::db_expr::value(1000))).cast(Type::big_int);
    const auto decimals = ruvia::db_expr::coalesce({ elementText("decimals"), elementText("digits") });
    const auto numericDecimals = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::coalesce({ decimals, ruvia::db_expr::value("") }), Op::regex, ruvia::db_expr::value("^-?[0-9]{1,18}$")), (decimals).cast(Type::big_int) } }), ruvia::db_expr::value(-1) });
    const auto missing = ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"observed_at">().name(), "point"));
    const auto storedPoint = ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">().name(), "point");
    const auto observedUnit = ruvia::db_expr::coalesce({ ruvia::db_expr::binary(storedPoint, Op::json_get_text, ruvia::db_expr::value("unit")), defaultText("unit", "") });
    const auto json = ruvia::db_expr::call("jsonb_build_object", { (ruvia::db_expr::value("id")).cast(ruvia::db_data_type::text), elementText("id"), (ruvia::db_expr::value("name")).cast(ruvia::db_data_type::text), elementText("name"), (ruvia::db_expr::value("value")).cast(ruvia::db_data_type::text), displayValue, (ruvia::db_expr::value("access")).cast(Type::text), defaultText("access", "ro"), (ruvia::db_expr::value("dataType")).cast(ruvia::db_data_type::text), defaultText("dataType", ""), (ruvia::db_expr::value("unit")).cast(ruvia::db_data_type::text), observedUnit, (ruvia::db_expr::value("visible")).cast(Type::text), (defaultText("visible", "true")).cast(Type::boolean), (ruvia::db_expr::value("quality")).cast(Type::text), ruvia::db_expr::coalesce({ ruvia::db_expr::binary(storedPoint, Op::json_get_text, ruvia::db_expr::value("quality")), ruvia::db_expr::value("missing") }), (ruvia::db_expr::value("scale")).cast(ruvia::db_data_type::text), ruvia::db_expr::value(1), (ruvia::db_expr::value("decimals")).cast(ruvia::db_data_type::text), numericDecimals, (ruvia::db_expr::value("group")).cast(ruvia::db_data_type::text), defaultText("group", ""), (ruvia::db_expr::value("encode")).cast(ruvia::db_data_type::text), defaultText("encode", ""), (ruvia::db_expr::value("sort")).cast(ruvia::db_data_type::text), ruvia::db_expr::column("sort_order", "numbered"), (ruvia::db_expr::value("protocol")).cast(ruvia::db_data_type::text), ruvia::db_expr::column("protocol", "numbered"), (ruvia::db_expr::value("observedAt")).cast(ruvia::db_data_type::text), ruvia::db_expr::case_when({ { missing, ruvia::db_expr::null() } }, observedAt), (ruvia::db_expr::value("updatedAt")).cast(ruvia::db_data_type::text), (ruvia::db_expr::binary((ruvia::db_expr::call("clock_timestamp")).extract(ruvia::db_date_part::epoch), Op::multiply, ruvia::db_expr::value(1000))).cast(Type::big_int), (ruvia::db_expr::value("source")).cast(ruvia::db_data_type::text), ruvia::db_expr::case_when({ { missing, (ruvia::db_expr::value("empty")).cast(ruvia::db_data_type::text) } }, (ruvia::db_expr::value("database")).cast(ruvia::db_data_type::text)) });
    auto pointsBuilder = context.db().template repository<service::telemetry::latest::persistence::DeviceLatestValueEntity>().query_builder("numbered");

    const std::array<ruvia::borrowed_text, 9> sourceColumns6{ { "device_id", "device_code", "protocol", "element", "protocol_order", "function_order", "element_order", "source_order", "point_order" } };
    pointsBuilder.with("configured", configured, { .columns_ = sourceColumns6 }).with("numbered", numbered).select({ { "device_id", (ruvia::db_expr::column("device_id", "numbered")).cast(Type::text) }, { "device_code", ruvia::db_expr::column("device_code", "numbered") }, { "protocol", ruvia::db_expr::column("protocol", "numbered") }, { "value3", elementText("id") }, { "value4", elementText("name") }, { "value5", observedUnit }, { "value6", displayValue }, { "value7", ruvia::db_expr::coalesce({ (observedAt).cast(Type::text), ruvia::db_expr::value("") }) }, { "value8", ruvia::db_expr::value("1") }, { "value9", ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(decimals, ruvia::db_expr::value("")), ruvia::db_expr::value("-1") }) }, { "value10", defaultText("group", "") }, { "value11", defaultText("encode", "") }, { "sort_order", (ruvia::db_expr::column("sort_order", "numbered")).cast(Type::text) }, { "value13", (json).cast(Type::text) } }).from_cte("numbered").template join<service::telemetry::latest::persistence::DeviceLatestValueEntity>(ruvia::db_join_type::left, "point", ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"device_id">().name(), "point"), Op::equal, ruvia::db_expr::column("device_id", "numbered")), Op::and_, ruvia::db_expr::binary(ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"element_id">().name(), "point"), Op::equal, elementText("id")))).owned())).add_order_by(ruvia::db_expr::column("device_id", "numbered")).add_order_by(ruvia::db_expr::column("protocol_order", "numbered")).add_order_by(ruvia::db_expr::column("function_order", "numbered")).add_order_by(ruvia::db_expr::column("element_order", "numbered"));
    const auto elements = co_await pointsBuilder.get_raw_many();
    static constexpr std::string_view kRefreshElementMetadataScript = R"lua(
local element_id = ARGV[1]
local ok, incoming = pcall(cjson.decode, ARGV[2])
if not ok or type(incoming) ~= 'table' then
  return redis.error_reply('invalid latest element metadata')
end
local existing = redis.call('HGET', KEYS[1], element_id)
if existing ~= false and existing ~= nil and existing ~= '' then
  local decoded_ok, previous = pcall(cjson.decode, existing)
  if decoded_ok and type(previous) == 'table' then
    if previous.value ~= nil then
      incoming.value = previous.value
      if incoming.dataType == 'BOOL' then
        if previous.value == true or previous.value == 1 or previous.value == '1' or previous.value == 'true' then
          incoming.value = '1'
        elseif previous.value == false or previous.value == 0 or previous.value == '0' or previous.value == 'false' then
          incoming.value = '0'
        end
      end
    end
    if previous.observedAt ~= nil then incoming.observedAt = previous.observedAt end
    if previous.updatedAt ~= nil then incoming.updatedAt = previous.updatedAt end
    if previous.source ~= nil then incoming.source = previous.source end
  end
end
redis.call('HSET', KEYS[1], element_id, cjson.encode(incoming))
return 1
)lua";
    auto pipeline = redis.pipeline();
    std::vector<std::vector<std::string>> commands;
    commands.reserve(elements.size() + elementIds.size());
    std::map<std::string, std::int64_t, std::less<>> lastReports;
    for (const auto& row : elements) {
        const std::string deviceId(row[0].value().value_or(std::string_view{}));
        const std::string elementId(row[3].value().value_or(std::string_view{}));
        elementIds[deviceId].push_back(elementId);
        commands.push_back({ "EVAL", std::string(kRefreshElementMetadataScript), "1", service::message::telemetry::latestKey(deviceId), elementId, std::string(row[13].value().value_or(std::string_view{})) });
        std::vector<std::string_view> views;
        views.reserve(commands.back().size());
        for (const auto& argument : commands.back()) {
            views.push_back(argument);
        }
        pipeline.command(views);
        if (!row[7].value().value_or(std::string_view{}).empty()) {
            const auto parsed = service::utils::parseInt64(
                std::optional<std::string_view>{ row[7].value().value_or(std::string_view{}) }
            );
            if (parsed) {
                auto& lastReport = lastReports[deviceId];
                lastReport = std::max(lastReport, *parsed);
            }
        }
    }
    for (const auto& [deviceId, ids] : elementIds) {
        commands.push_back({ "HSET", service::message::telemetry::latestKey(deviceId), "_element_ids", jsonKeySet(ids) });
        std::vector<std::string_view> views;
        views.reserve(commands.back().size());
        for (const auto& argument : commands.back()) {
            views.push_back(argument);
        }
        pipeline.command(views);
    }
    if (!commands.empty()) {
        co_await executeProjectionPipeline(std::move(pipeline), "project latest elements");
    }

    if (!lastReports.empty()) {
        auto reportPipeline = redis.pipeline();
        std::vector<std::vector<std::string>> reportCommands;
        reportCommands.reserve(lastReports.size() * 2);
        for (const auto& [deviceId, lastReport] : lastReports) {
            const auto window =
                onlineWindows.contains(deviceId) ? onlineWindows.at(deviceId) : 300000;
            const auto onlineUntil = lastReport + window;
            const auto online = onlineUntil >= nowMs;
            const auto state = online ? std::string_view("online") : std::string_view("offline");
            const auto reason = online ? std::string_view{} : std::string_view("data_stale");
            const auto lastReportText = std::to_string(lastReport);
            const auto onlineUntilText = std::to_string(onlineUntil);
            reportCommands.push_back(
                { "HSET", service::message::telemetry::runtimeKey(deviceId), "last_report_at_ms", lastReportText, "online_until_ms", onlineUntilText, "state", std::string(state), "state_reason", std::string(reason), "updated_at_ms", now }
            );
            std::vector<std::string_view> views(reportCommands.back().begin(), reportCommands.back().end());
            reportPipeline.command(views);
            reportCommands.push_back({ "HSET", service::message::telemetry::latestKey(deviceId), "_state", stateJson(state, reason, lastReportText, onlineUntilText, now), "_updated_at_ms", now });
            std::vector<std::string_view> latestViews(reportCommands.back().begin(), reportCommands.back().end());
            reportPipeline.command(latestViews);
            reportCommands.push_back({ "ZADD", onlineDeadlinesKey(), std::to_string(onlineUntil), deviceId });
            std::vector<std::string_view> deadlineViews(reportCommands.back().begin(), reportCommands.back().end());
            reportPipeline.command(deadlineViews);
        }
        co_await executeProjectionPipeline(std::move(reportPipeline), "project latest state");
    }
    if (notify) {
        co_await signalFreshness(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId);
        std::vector<std::string> projectedIds;
        projectedIds.reserve(devices.size());
        for (const auto& row : devices) {
            projectedIds.emplace_back(row[0].value().value_or(std::string_view{}));
        }
        co_await publishRealtimeChange(redis, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, projectedIds);
    }
}

template <typename Context>
ruvia::task<void> projectDevice(Context& context, std::string_view id) {
    const std::vector<std::string> ids{ std::string(id) };
    co_await project(context, ProjectionScope::Device, ids, false, true);
}

template <typename Context>
ruvia::task<void> projectProtocol(Context& context, std::string_view id) {
    const std::vector<std::string> ids{ std::string(id) };
    co_await project(context, ProjectionScope::Protocol, ids, false, true);
}

inline ruvia::task<void> hydrateRecords(ruvia::web_worker_context& context) {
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
        ruvia::db_query page;
        auto pageBuilder = context.db().template repository<service::configuration::persistence::DeviceEntity>().query_builder();
        pageBuilder.select({ { "id", (ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name())).cast(ruvia::db_data_type::text) } }).and_where(ruvia::db_predicate((ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"deleted_at">().name()))).owned())).and_where(ruvia::db_predicate((ruvia::db_expr::binary(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name()), ruvia::db_binary_operator::greater, (ruvia::db_expr::value(cursor)).cast(ruvia::db_data_type::uuid))).owned())).add_order_by(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name())).limit(kHydrationBatchSize);
        const auto devices = co_await pageBuilder.get_raw_many();
        if (devices.empty()) {
            break;
        }

        std::vector<std::string> ids;
        ids.reserve(devices.size());
        for (const auto& row : devices) {
            ids.emplace_back(row[0].value().value_or(std::string_view{}));
        }
        cursor.assign(devices[devices.size() - 1][0].value().value_or(std::string_view{}));
        if (!ids.empty()) {
            co_await project(context, ProjectionScope::Device, ids, false, true, false);
            projected = true;
        }
        if (devices.size() < kHydrationBatchSize) {
            break;
        }
    }
    if (projected) {
        co_await signalFreshness(context.redis(), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, context.worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId);
        co_await publishRealtimeChange(context.redis(), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels);
    }
}

inline ruvia::task<void> hydrate(ruvia::web_worker_context& context) {
    const auto& identity = context.worker_state<std::optional<service::common::WorkerIdentity>>().value();
    co_await service::utils::initializeOnce(
        context,
        service::message::lock::kLatestHydration,
        service::message::telemetry::startupHydrationKey(identity.instanceId),
        hydrateRecords
    );
}

} // namespace service::telemetry::latest
