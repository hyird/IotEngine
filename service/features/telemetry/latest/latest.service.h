#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/advisory_lock.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/common/message_live.h"
#include "service/common/redis_scope.h"
#include "service/common/worker.h"
#include "service/features/live/live.service.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/telemetry/latest/latest.entity.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/startup.h"

namespace service::telemetry::latest {

inline constexpr std::string_view kOnlineDeadlinesBase =
    service::message::telemetry::kOnlineDeadlinesBase;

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
ruvia::task<std::int64_t> deadlineTimeMilliseconds(const Redis& redis) {
    const auto clock = co_await redis.command("TIME");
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

template <typename Redis>
ruvia::task<void> initializeDevice(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view deviceId, std::string_view deviceCode) {
    const auto now = std::to_string(co_await deadlineTimeMilliseconds(redis));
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
    (void)co_await redis.command("ZREM", kOnlineDeadlinesBase, deviceId);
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
// protocol, observed at, updated at, source, online window, values JSON, publication sequence.
// A point is replaced by a later observation; at the same observation time the
// later publication sequence wins, so successive derived outputs keep calculation order.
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
    if observed_at > current or (observed_at == current and ARGV[9] >= tostring(previous.sequence or '')) then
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
        source = ARGV[6],
        sequence = ARGV[9]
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
    const auto nowText = std::to_string(co_await deadlineTimeMilliseconds(redis));
    std::vector<std::vector<std::string>> calls;
    calls.reserve(messages.size());
    for (const auto& parsed : messages) {
        calls.push_back({ deadlinesKey, wakeStream, inputChannel, parsed.deviceId, parsed.deviceCode, parsed.protocol, std::to_string(parsed.observedAtMs), nowText, parsed.source, std::to_string(parsed.onlineWindowMs), parsed.valuesJson, parsed.sequence });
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

// Reads Redis TIME in milliseconds for consistent deadline comparisons.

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
ruvia::task<void> expireStaleForKey(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view deadlineKey) {
    const auto now = std::to_string(co_await deadlineTimeMilliseconds(redis));
    const auto due = co_await redis.command("ZRANGEBYSCORE", deadlineKey, "-inf", now, "LIMIT", "0", "1000");
    if (due.kind() != ruvia::redis_value::kind_type::array) {
        service::utils::redis::throwValue("read device online deadlines", due);
    }
    std::vector<std::vector<std::string>> calls;
    calls.reserve(due.array().size());
    for (const auto& code : due.array()) {
        if (code.kind() == ruvia::redis_value::kind_type::string) {
            calls.push_back({ std::string(deadlineKey), std::string(code.string()), now });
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
            ids.push_back(std::move(calls[index][1]));
        }
    }
    if (!ids.empty()) {
        co_await publishRealtimeChange(redis, scope, ids);
    }
}

template <typename Redis>
ruvia::task<void> expireStale(const Redis& redis, const service::message::RedisChannelScope& scope) {
    co_await expireStaleForKey(redis, scope, kOnlineDeadlinesBase);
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
    std::string_view deadlineKey
) {
    const auto reply = co_await redis.command("ZRANGE", deadlineKey, "0", "0", "WITHSCORES");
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
    const auto selected = [&]() {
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
            .where(ruvia::db_expr::binary(Source::column<"protocol_config_id">("s").to_expr(), Op::in, ruvia::db_expr::list(sourceIds)));
        return ruvia::db_expr::binary(match, Op::or_, ruvia::db_expr::binary(Device::column<"id">("d").to_expr(), Op::in, ruvia::db_expr::subquery(sources)));
    };
    const auto redisExecutor = redis(context);
    const auto nowMs = co_await deadlineTimeMilliseconds(redisExecutor);
    const auto now = std::to_string(nowMs);
    const auto timeout = ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"protocol_params">().name(), "d"), "online_timeout");
    const auto parsedTimeout = ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ timeout, ruvia::db_expr::value("") }), "^[0-9]{1,8}$"), ruvia::db_expr::least({ ruvia::db_expr::greatest({ (timeout).cast(Type::big_int), ruvia::db_expr::value(std::int64_t{ 1 }) }), ruvia::db_expr::value(std::int64_t{ 31536000 }) }) } });
    auto deviceQueryBuilder = db(context).template repository<service::configuration::persistence::DeviceEntity>().query_builder("d");
    deviceQueryBuilder.select({ { "id", (ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name(), "d")).cast(Type::text) }, { "protocol_params", ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"protocol_params">().name(), "d"), "device_code") }, { "value2", ruvia::db_expr::binary(ruvia::db_expr::coalesce({ parsedTimeout, ruvia::db_expr::value(std::int64_t{ 300 }) }), Op::multiply, ruvia::db_expr::value(std::int64_t{ 1000 })) } }).and_where(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"deleted_at">().name(), "d").is_null()).and_where(selected().is_true()).add_order_by(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name(), "d"));
    const auto devices = co_await deviceQueryBuilder.get_raw_many();
    if (devices.empty()) {
        co_return;
    }

    std::set<std::string, std::less<>> recoveryDeviceIds;
    std::map<std::string, std::string, std::less<>> preservedDeadlines;
    if (preserveExisting) {
        auto existencePipeline = redisExecutor.pipeline();
        for (const auto& row : devices) {
            const auto deviceId = row[0].value().value_or(std::string_view{});
            existencePipeline.command("HMGET", service::message::telemetry::latestKey(deviceId), "_device_id", "_element_ids");
            existencePipeline.command("HMGET", service::message::telemetry::runtimeKey(deviceId), "device_id", "online_until_ms");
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

    auto metaPipeline = redisExecutor.pipeline();
    std::map<std::string, std::int64_t, std::less<>> onlineWindows;
    std::map<std::string, std::vector<std::string>, std::less<>> elementIds;
    for (const auto& row : devices) {
        const std::string deviceId(row[0].value().value_or(std::string_view{}));
        const auto deviceCode = row[1].value().value_or(std::string_view{});
        const auto latestKey = service::message::telemetry::latestKey(deviceId);
        const auto runtimeKey = service::message::telemetry::runtimeKey(deviceId);
        const bool recovering = recoveryDeviceIds.contains(deviceId);
        onlineWindows.insert_or_assign(
            deviceId,
            service::utils::parseInt64(std::optional<std::string_view>{ row[2].value().value_or(std::string_view{}) })
                .value_or(300000)
        );
        elementIds.insert_or_assign(deviceId, std::vector<std::string>{});
        if (recovering) {
            metaPipeline.command("DEL", latestKey);
            metaPipeline.command("DEL", runtimeKey);
        }
        metaPipeline.command("HSET", latestKey, "_device_id", deviceId, "_device_code", deviceCode, "_updated_at_ms", now);
        metaPipeline.command("HSETNX", latestKey, "_state", stateJson("offline", "no_data", {}, {}, now));
        if (resetRuntime || recovering) {
            metaPipeline.command("HSET", runtimeKey, "device_id", deviceId, "device_code", deviceCode, "updated_at_ms", now, "state", "offline", "state_reason", recovering ? "no_data" : "startup");
        } else {
            metaPipeline.command("HSET", runtimeKey, "device_id", deviceId, "device_code", deviceCode, "updated_at_ms", now);
        }
        if (recovering) {
            metaPipeline.command("ZREM", kOnlineDeadlinesBase, deviceId);
        } else if (const auto deadline = preservedDeadlines.find(deviceId); deadline != preservedDeadlines.end()) {
            metaPipeline.command("ZADD", kOnlineDeadlinesBase, deadline->second, deviceId);
        }
    }
    co_await executeProjectionPipeline(std::move(metaPipeline), "project latest metadata");

    // Display order is metadata only: native arrays retain their acquisition order.
    const auto pointPosition = [](const ruvia::db_expr& config, const ruvia::db_expr& id) {
        ruvia::pg_query positions;
        const std::array<ruvia::db_source_column, 2> columns{ { { .name_ = "id" }, { .name_ = "position" } } };
        const auto order = ruvia::pg_expr::json_get(config, "pointOrder");
        const auto array = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { order }), Op::equal, ruvia::db_expr::value("array")), order } }, (ruvia::db_expr::value("[]")).cast(Type::jsonb));
        positions.select({ ruvia::db_expr::call("min", { ruvia::db_expr::column("position", "display_order") }) })
            .from_function(ruvia::db_expr::call("jsonb_array_elements_text", { array }), "display_order", { .with_ordinality_ = true, .columns_ = columns })
            .where(ruvia::db_expr::column("id", "display_order") == id);
        return ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(positions.query()), (ruvia::db_expr::value(2147483647)).cast(Type::big_int) });
    };
    const auto configuredProtocol = [&](std::string_view protocol, std::string_view arrayKey, int order) {
        ruvia::pg_query query;
        query.from(service::configuration::persistence::DeviceEntity::table_name(), "d")
            .join(ruvia::db_join_type::inner, service::configuration::persistence::DeviceModelEntity::table_name(), ruvia::db_expr::column(service::configuration::persistence::DeviceModelEntity::column<"device_id">().name(), "p") == ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name(), "d"), "p")
            .and_where(ruvia::db_expr::column(service::configuration::persistence::DeviceModelEntity::column<"protocol">().name(), "p") == ruvia::db_expr::value(protocol))
            .and_where(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"deleted_at">().name(), "d").is_null())
            .and_where(selected());
        const auto entries = ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::column(service::configuration::persistence::DeviceModelEntity::column<"config">().name(), "p"), arrayKey), (ruvia::db_expr::value("[]")).cast(Type::jsonb) }) });
        std::vector<ruvia::db_selection> columns{ ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name(), "d"),
                                                  ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"protocol_params">().name(), "d"), "device_code"),
                                                  ruvia::db_expr::column(service::configuration::persistence::DeviceModelEntity::column<"protocol">().name(), "p"),
                                                  ruvia::db_expr::column("element"),
                                                  (ruvia::db_expr::value(order)).cast(Type::integer) };
        if (protocol == "SL651" && arrayKey == "funcs") {

            const std::array<ruvia::db_source_column, 2> sourceColumns1{ { { .name_ = "function" }, { .name_ = "function_position" } } };
            query.join_function(ruvia::db_join_type::cross, entries, {}, "functions", { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns1 });
            const auto fieldArray = [&](std::string_view key) {
                return ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::column("function"), key), (ruvia::db_expr::value("[]")).cast(Type::jsonb) });
            };

            const std::array<ruvia::db_source_column, 2> sourceColumns2{ { { .name_ = "element" }, { .name_ = "element_position" } } };
            query.join_function(ruvia::db_join_type::cross, ruvia::db_expr::call("jsonb_array_elements", { ruvia::pg_expr::json_concat(fieldArray("elements"), fieldArray("responseElements")) }), {}, "elements", { .lateral_ = true, .with_ordinality_ = true, .columns_ = sourceColumns2 });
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
        const auto visibility = ruvia::db_expr::binary(ruvia::pg_expr::json_get(configuration, "pointVisibility"), Op::json_get, ruvia::pg_expr::json_get_text(element, "id"));
        auto writable = ruvia::db_expr::value(false);
        if (arrayKey != "derivedPoints") {
            if (protocol == "SL651") {
                const auto inputCount = ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::column("function"), "elements"), (ruvia::db_expr::value("[]")).cast(Type::jsonb) }) });
                writable = ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::pg_expr::json_get_text(ruvia::db_expr::column("function"), "dir"), Op::equal, ruvia::db_expr::value("DOWN")), Op::and_, ruvia::db_expr::binary(ruvia::db_expr::column("element_position"), Op::less_equal, inputCount));
                writable = ruvia::db_expr::binary(writable, Op::and_, ruvia::db_expr::binary(ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "encode"), ruvia::db_expr::value("") }), Op::not_equal, ruvia::db_expr::value("JPEG")));
            } else {
                writable = ruvia::db_expr::binary(ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "writable"), ruvia::db_expr::value("false") }) }), Op::in, ruvia::db_expr::list({ ruvia::db_expr::value("true"), ruvia::db_expr::value("t"), ruvia::db_expr::value("1") }));
            }
        }
        if (arrayKey == "derivedPoints") {
            const auto type = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "dataType"), ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::pg_expr::json_get_text(element, "valueType"), Op::equal, ruvia::db_expr::value("boolean")), ruvia::db_expr::value("BOOL") } }, ruvia::db_expr::value("FLOAT64")) });
            columns[3] = ruvia::pg_expr::json_concat(element, ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("dataType")).cast(Type::text), type }));
        }
        columns[3] = ruvia::pg_expr::json_concat(columns[3].expression_, ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("visible")).cast(Type::text), ruvia::db_expr::coalesce({ visibility, ruvia::pg_expr::json_get(element, "visible"), (ruvia::db_expr::value("true")).cast(Type::jsonb) }), (ruvia::db_expr::value("access")).cast(Type::text), ruvia::db_expr::case_when({ { writable, ruvia::db_expr::value("rw") } }, ruvia::db_expr::value("ro")) }));
        const auto rowId = ruvia::pg_expr::json_get_text(protocol == "SL651" && arrayKey == "funcs" ? ruvia::db_expr::column("function") : element, "id");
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
        ruvia::pg_query query;
        query.from(Device::table_name(), "d")
            .join(ruvia::db_join_type::inner, Source::table_name(), Source::column<"device_id">("s").to_expr() == Device::column<"id">("d").to_expr(), "s")
            .and_where(Device::column<"deleted_at">("d").is_null())
            .and_where(selected());
        auto config = Source::column<"derived_config">("s").to_expr();
        if (sourceKind != 2) {
            query.join(ruvia::db_join_type::inner, Model::table_name(), Model::column<"id">("p").to_expr() == Source::column<"protocol_config_id">("s").to_expr(), "p");
            config = Model::column<"config">("p").to_expr();
        }
        const auto entries = ruvia::db_expr::call("jsonb_array_elements", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(config, derived ? "derivedPoints" : "points"), (ruvia::db_expr::value("[]")).cast(Type::jsonb) }) });
        const std::array<ruvia::db_source_column, 2> entryColumns{ { { .name_ = "element" }, { .name_ = "position" } } };
        query.join_function(ruvia::db_join_type::cross, entries, {}, "entry", { .lateral_ = true, .with_ordinality_ = true, .columns_ = entryColumns });
        const auto element = ruvia::db_expr::column("element", "entry");
        const auto elementId = ruvia::pg_expr::json_get_text(element, "id");
        auto writable = ruvia::db_expr::value(false);
        if (!derived) {
            query.join(ruvia::db_join_type::inner, Binding::table_name(), Binding::column<"device_id">("b").to_expr() == Source::column<"device_id">("s").to_expr() && (Binding::column<"point_id">("b").to_expr()).cast(Type::text) == elementId, "b");
            writable = ruvia::db_expr::binary(Binding::column<"kind">("b").to_expr(), Op::equal, ruvia::db_expr::value("DO"));
        }
        const auto kind = ruvia::pg_expr::json_get_text(element, "kind");
        const auto currentUnit = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(element, "unit"), ruvia::db_expr::value("")), ruvia::db_expr::value("uA") });
        const auto currentType = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(currentUnit, Op::equal, ruvia::db_expr::value("mA")), ruvia::db_expr::value("DOUBLE") } }, ruvia::db_expr::value("INT64"));
        const auto metadata = ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("visible")).cast(Type::text), ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(element, "visible"), (ruvia::db_expr::value("true")).cast(Type::jsonb) }), (ruvia::db_expr::value("access")).cast(Type::text), ruvia::db_expr::case_when({ { writable, ruvia::db_expr::value("rw") } }, ruvia::db_expr::value("ro")), (ruvia::db_expr::value("unit")).cast(Type::text), derived ? ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "unit"), ruvia::db_expr::value("") }) : ruvia::db_expr::case_when({ { ruvia::db_expr::binary(kind, Op::equal, ruvia::db_expr::value("AI")), currentUnit } }, ruvia::db_expr::value("")), (ruvia::db_expr::value("dataType")).cast(Type::text), derived ? ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(element, "dataType"), ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::pg_expr::json_get_text(element, "valueType"), Op::equal, ruvia::db_expr::value("boolean")), ruvia::db_expr::value("BOOL") } }, ruvia::db_expr::value("FLOAT64")) }) : ruvia::db_expr::case_when({ { ruvia::db_expr::binary(kind, Op::equal, ruvia::db_expr::value("AI")), currentType } }, ruvia::db_expr::value("BOOL")) });
        query.select({ Device::column<"id">("d").to_expr(), ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("d").to_expr(), "device_code"), (ruvia::db_expr::value("ExternalIO")).cast(Type::text), ruvia::pg_expr::json_concat(element, metadata), (ruvia::db_expr::value(6 + sourceKind)).cast(Type::integer), ruvia::db_expr::column("position", "entry"), (ruvia::db_expr::value(0)).cast(Type::big_int), (ruvia::db_expr::value(sourceKind == 2 ? 8 : 6)).cast(Type::integer), pointPosition(config, elementId) });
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
    const auto elementText = [&](std::string_view key) {
        return ruvia::pg_expr::json_get_text(ruvia::db_expr::column("element", "numbered"), key);
    };
    const auto defaultText = [&](std::string_view key, std::string_view fallback) {
        return ruvia::db_expr::coalesce({ elementText(key), ruvia::db_expr::value(fallback) });
    };
    const auto pointValue = ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">().name(), "point"), "value");
    const auto displayValue = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { ruvia::pg_expr::json_get(ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">().name(), "point"), "value") }), Op::equal, ruvia::db_expr::value("boolean")), ruvia::db_expr::case_when({ { (pointValue).cast(Type::boolean), ruvia::db_expr::value("1") } }, ruvia::db_expr::value("0")) } }, ruvia::db_expr::coalesce({ pointValue, ruvia::db_expr::value("-") }));
    const auto observedAt = (ruvia::db_expr::binary((ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"observed_at">().name(), "point")).extract(ruvia::db_date_part::epoch), Op::multiply, ruvia::db_expr::value(1000))).cast(Type::big_int);
    const auto decimals = ruvia::db_expr::coalesce({ elementText("decimals"), elementText("digits") });
    const auto numericDecimals = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ decimals, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), (decimals).cast(Type::big_int) } }), ruvia::db_expr::value(-1) });
    const auto missing = ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"observed_at">().name(), "point"));
    const auto storedPoint = ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"value">().name(), "point");
    const auto observedUnit = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(storedPoint, "unit"), defaultText("unit", "") });
    const auto json = ruvia::pg_expr::jsonb_build_object({ (ruvia::db_expr::value("id")).cast(ruvia::db_data_type::text), elementText("id"), (ruvia::db_expr::value("name")).cast(ruvia::db_data_type::text), elementText("name"), (ruvia::db_expr::value("value")).cast(ruvia::db_data_type::text), displayValue, (ruvia::db_expr::value("access")).cast(Type::text), defaultText("access", "ro"), (ruvia::db_expr::value("dataType")).cast(ruvia::db_data_type::text), defaultText("dataType", ""), (ruvia::db_expr::value("unit")).cast(ruvia::db_data_type::text), observedUnit, (ruvia::db_expr::value("visible")).cast(Type::text), (defaultText("visible", "true")).cast(Type::boolean), (ruvia::db_expr::value("quality")).cast(Type::text), ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(storedPoint, "quality"), ruvia::db_expr::value("missing") }), (ruvia::db_expr::value("scale")).cast(ruvia::db_data_type::text), ruvia::db_expr::value(1), (ruvia::db_expr::value("decimals")).cast(ruvia::db_data_type::text), numericDecimals, (ruvia::db_expr::value("group")).cast(ruvia::db_data_type::text), defaultText("group", ""), (ruvia::db_expr::value("encode")).cast(ruvia::db_data_type::text), defaultText("encode", ""), (ruvia::db_expr::value("sort")).cast(ruvia::db_data_type::text), ruvia::db_expr::column("sort_order", "numbered"), (ruvia::db_expr::value("protocol")).cast(ruvia::db_data_type::text), ruvia::db_expr::column("protocol", "numbered"), (ruvia::db_expr::value("observedAt")).cast(ruvia::db_data_type::text), ruvia::db_expr::case_when({ { missing, ruvia::db_expr::null() } }, observedAt), (ruvia::db_expr::value("sequence")).cast(ruvia::db_data_type::text), ruvia::db_expr::case_when({ { missing, ruvia::db_expr::null() } }, ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"sequence">().name(), "point")), (ruvia::db_expr::value("updatedAt")).cast(ruvia::db_data_type::text), (ruvia::db_expr::binary((ruvia::pg_expr::clock_timestamp()).extract(ruvia::db_date_part::epoch), Op::multiply, ruvia::db_expr::value(1000))).cast(Type::big_int), (ruvia::db_expr::value("source")).cast(ruvia::db_data_type::text), ruvia::db_expr::case_when({ { missing, (ruvia::db_expr::value("empty")).cast(ruvia::db_data_type::text) } }, (ruvia::db_expr::value("database")).cast(ruvia::db_data_type::text)) });
    auto pointsBuilder = db(context).template repository<service::telemetry::latest::persistence::DeviceLatestValueEntity>().query_builder("numbered");

    const std::array<ruvia::borrowed_text, 9> sourceColumns6{ { "device_id", "device_code", "protocol", "element", "protocol_order", "function_order", "element_order", "source_order", "point_order" } };
    pointsBuilder.with("configured", configured.query(), { .columns_ = sourceColumns6 }).with("numbered", numbered).select({ { "device_id", (ruvia::db_expr::column("device_id", "numbered")).cast(Type::text) }, { "device_code", ruvia::db_expr::column("device_code", "numbered") }, { "protocol", ruvia::db_expr::column("protocol", "numbered") }, { "value3", elementText("id") }, { "value4", elementText("name") }, { "value5", observedUnit }, { "value6", displayValue }, { "value7", ruvia::db_expr::coalesce({ (observedAt).cast(Type::text), ruvia::db_expr::value("") }) }, { "value8", ruvia::db_expr::value("1") }, { "value9", ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(decimals, ruvia::db_expr::value("")), ruvia::db_expr::value("-1") }) }, { "value10", defaultText("group", "") }, { "value11", defaultText("encode", "") }, { "sort_order", (ruvia::db_expr::column("sort_order", "numbered")).cast(Type::text) }, { "value13", (json).cast(Type::text) } }).from_cte("numbered").template join<service::telemetry::latest::persistence::DeviceLatestValueEntity>(ruvia::db_join_type::left, "point", ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"device_id">().name(), "point") == ruvia::db_expr::column("device_id", "numbered") && ruvia::db_expr::column(service::telemetry::latest::persistence::DeviceLatestValueEntity::column<"element_id">().name(), "point") == elementText("id")).add_order_by(ruvia::db_expr::column("device_id", "numbered")).add_order_by(ruvia::db_expr::column("protocol_order", "numbered")).add_order_by(ruvia::db_expr::column("function_order", "numbered")).add_order_by(ruvia::db_expr::column("element_order", "numbered"));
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
    if previous.sequence ~= nil then incoming.sequence = previous.sequence end
  end
end
redis.call('HSET', KEYS[1], element_id, cjson.encode(incoming))
return 1
)lua";
    std::map<std::string, std::int64_t, std::less<>> lastReports;

    struct ElementRefreshItem final {
        std::string key;
        std::string elementId;
        std::string payload;
    };

    std::vector<ElementRefreshItem> refreshItems;
    refreshItems.reserve(elements.size());
    for (const auto& row : elements) {
        const std::string deviceId(row[0].value().value_or(std::string_view{}));
        const std::string elementId(row[3].value().value_or(std::string_view{}));
        elementIds[deviceId].push_back(elementId);
        refreshItems.push_back({
            service::message::telemetry::latestKey(deviceId),
            elementId,
            std::string(row[13].value().value_or(std::string_view{})),
        });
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
    if (!refreshItems.empty()) {
        thread_local std::string refreshElementSha1;
        (void)co_await service::utils::redis::evalShaPipeline(
            redisExecutor,
            refreshElementSha1,
            kRefreshElementMetadataScript,
            "project latest elements",
            [&](auto& pipeline, std::string_view sha) {
                for (const auto& item : refreshItems) {
                    const std::string_view keys[]{ item.key };
                    const std::string_view args[]{ item.elementId, item.payload };
                    pipeline.eval_sha(sha, keys, args);
                }
            }
        );
    }
    if (!elementIds.empty()) {
        auto pipeline = redisExecutor.pipeline();
        for (const auto& [deviceId, ids] : elementIds) {
            pipeline.command("HSET", service::message::telemetry::latestKey(deviceId), "_element_ids", jsonKeySet(ids));
        }
        co_await executeProjectionPipeline(std::move(pipeline), "project latest element ids");
    }

    if (!lastReports.empty()) {
        auto reportPipeline = redisExecutor.pipeline();
        for (const auto& [deviceId, lastReport] : lastReports) {
            const auto rawWindow =
                onlineWindows.contains(deviceId) ? onlineWindows.at(deviceId) : std::int64_t{ 300000 };
            const auto window = std::clamp<std::int64_t>(rawWindow, 1000, std::int64_t{ 31536000 } * 1000);
            const auto onlineUntil = lastReport > (std::numeric_limits<std::int64_t>::max)() - window
                ? (std::numeric_limits<std::int64_t>::max)()
                : lastReport + window;
            const auto online = onlineUntil >= nowMs;
            const auto state = online ? std::string_view("online") : std::string_view("offline");
            const auto reason = online ? std::string_view{} : std::string_view("data_stale");
            const auto lastReportText = std::to_string(lastReport);
            const auto onlineUntilText = std::to_string(onlineUntil);
            reportPipeline.command("HSET", service::message::telemetry::runtimeKey(deviceId), "last_report_at_ms", lastReportText, "online_until_ms", onlineUntilText, "state", state, "state_reason", reason, "updated_at_ms", now);
            reportPipeline.command("HSET", service::message::telemetry::latestKey(deviceId), "_state", stateJson(state, reason, lastReportText, onlineUntilText, now), "_updated_at_ms", now);
            reportPipeline.command("ZADD", kOnlineDeadlinesBase, onlineUntilText, deviceId);
        }
        co_await executeProjectionPipeline(std::move(reportPipeline), "project latest state");
    }
    if (notify) {
        co_await signalFreshness(redisExecutor, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId);
        std::vector<std::string> projectedIds;
        projectedIds.reserve(devices.size());
        for (const auto& row : devices) {
            projectedIds.emplace_back(row[0].value().value_or(std::string_view{}));
        }
        co_await publishRealtimeChange(redisExecutor, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, projectedIds);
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
        auto pageBuilder = ruvia::db(context).template repository<service::configuration::persistence::DeviceEntity>().query_builder();
        pageBuilder.select({ { "id", (ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name())).cast(ruvia::db_data_type::text) } }).and_where(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"deleted_at">().name()).is_null()).and_where(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name()) > (ruvia::db_expr::value(cursor)).cast(ruvia::db_data_type::uuid)).add_order_by(ruvia::db_expr::column(service::configuration::persistence::DeviceEntity::column<"id">().name())).limit(kHydrationBatchSize);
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
        co_await signalFreshness(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, context.worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId);
        co_await publishRealtimeChange(ruvia::redis(context), context.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels);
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
