#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/collector/collector.message.h"
#include "service/common/live/live.message.h"
#include "service/common/messaging/redis_scope.h"
#include "service/common/messaging/stream.h"
#include "service/common/telemetry/parsed.message.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/worker/identity.h"
#include "service/features/live/live.processor.h"
#include "service/features/messaging/messaging.transport.h"
#include "service/features/telemetry/latest/latest.entity.h"
#include "service/infra/redis/commands.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/utils/number.h"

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

std::string jsonKeySet(const std::vector<std::string>& keys);

std::string stateJson(std::string_view state, std::string_view reason, std::string_view lastReport, std::string_view onlineUntil, std::string_view updatedAt);

template <typename Pipeline>
ruvia::task<void> executeProjectionPipeline(Pipeline pipeline, std::string_view operation) {
    const auto replies = co_await std::move(pipeline).exec();
    service::infra::redis::requirePipelineSuccess(operation, replies);
}

template <typename Redis>
ruvia::task<void> initializeDevice(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view deviceId, std::string_view deviceCode) {
    const auto now = std::to_string(co_await service::infra::redis::clockMilliseconds(redis));
    const std::vector<message::StreamField> runtimeFields{
        { "device_id", std::string(deviceId) },
        { "device_code", std::string(deviceCode) },
        { "state", "offline" },
        { "state_reason", "no_connection" },
        { "updated_at_ms", now }
    };
    co_await service::infra::redis::writeHashFields(redis, service::message::telemetry::runtimeKey(deviceId), runtimeFields);
    const std::vector<message::StreamField> latestFields{
        { "_device_id", std::string(deviceId) },
        { "_device_code", std::string(deviceCode) },
        { "_state", stateJson("offline", "no_connection", {}, {}, now) },
        { "_updated_at_ms", now }
    };
    co_await service::infra::redis::writeHashFields(redis, service::message::telemetry::latestKey(deviceId), latestFields);
    const std::string ids[]{ std::string(deviceId) };
    co_await publishRealtimeChange(redis, scope, ids);
}

template <typename Redis>
ruvia::task<void> eraseDevice(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view deviceId) {
    const auto connection = service::message::collector::connectionKey(deviceId);
    const auto connectionDeadlines = persistence::DeviceConnectionDeadline::key();
    const std::array<std::string_view, 2> keys{ connection, connectionDeadlines };
    const std::array<std::string_view, 1> arguments{ deviceId };
    static const ruvia::redis_script script{ persistence::DeviceConnectionDeadline::eraseScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() != 1) {
        service::infra::redis::throwReplyError("erase device connection deadline", reply);
    }
    (void)co_await redis.del(service::message::telemetry::runtimeKey(deviceId));
    (void)co_await redis.del(service::message::telemetry::latestKey(deviceId));
    (void)co_await redis.zrem(kOnlineDeadlinesBase, deviceId);
    const std::string ids[]{ std::string(deviceId) };
    co_await publishRealtimeChange(redis, scope, ids);
}

template <typename Redis>
ruvia::task<void> signalFreshness(const Redis& redis, const service::message::RedisChannelScope& scope) {
    co_await service::messaging::stream::publishWake(
        redis,
        scope,
        service::message::wake::kFreshness
    );
}

// Applies one parsed message to the device's latest/runtime hashes.
// KEYS: online deadlines, freshness wake channel. ARGV: device id, code,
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
    redis.call('PUBLISH', KEYS[2], '1')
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
ruvia::task<void> update(const Redis& redis, const service::message::RedisChannelScope& scope, const std::vector<service::message::ParsedDeviceMessage>& messages) {
    if (messages.empty()) {
        co_return;
    }
    static const ruvia::redis_script script{ kUpdateLatestScript };
    const auto deadlinesKey = onlineDeadlinesKey();
    const auto wakeChannel = service::message::wake::channel(scope, service::message::wake::kFreshness);
    const auto nowText = std::to_string(co_await service::infra::redis::clockMilliseconds(redis));
    const std::string_view keys[]{ deadlinesKey, wakeChannel };
    const auto touched = co_await service::infra::redis::evalShaPipeline(redis, script, "device latest update", messages.size(), [&](auto& batch, std::string_view sha, std::size_t index) {
        const auto& parsed = messages[index];
        const auto observed = std::to_string(parsed.observedAtMs);
        const auto window = std::to_string(parsed.onlineWindowMs);
        const std::string_view args[]{ parsed.deviceId, parsed.deviceCode, parsed.protocol, observed, nowText, parsed.source, window, parsed.valuesJson, parsed.sequence };
        batch.eval_sha(sha, keys, args);
    });
    std::set<std::string, std::less<>> deviceIds;
    for (std::size_t index = 0; index < messages.size(); ++index) {
        if (touched[index].integer() == 1) {
            deviceIds.emplace(messages[index].deviceId);
        }
    }
    if (deviceIds.empty()) {
        co_return;
    }
    const std::vector<std::string> ids(deviceIds.begin(), deviceIds.end());
    co_await publishRealtimeChange(redis, scope, ids);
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
ruvia::task<void> expireStaleForKey(const Redis& redis, const service::message::RedisChannelScope& scope, std::string_view deadlineKey) {
    const auto now = std::to_string(co_await service::infra::redis::clockMilliseconds(redis));
    auto due = co_await redis.template command<std::vector<std::string>>("ZRANGEBYSCORE", deadlineKey, "-inf", now, "LIMIT", "0", "1000");
    if (due.empty()) {
        co_return;
    }
    static const ruvia::redis_script script{ kExpireStaleScript };
    const std::string_view keys[]{ deadlineKey };
    const auto expired = co_await service::infra::redis::evalShaPipeline(redis, script, "expire device online deadline", due.size(), [&](auto& batch, std::string_view sha, std::size_t index) {
        const std::string_view args[]{ due[index], now };
        batch.eval_sha(sha, keys, args);
    });
    std::vector<std::string> ids;
    for (std::size_t index = 0; index < due.size(); ++index) {
        if (expired[index].integer() == 1) {
            ids.push_back(std::move(due[index]));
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
    static const ruvia::redis_script script{ persistence::DeviceConnectionDeadline::expireScript };
    const auto reply = co_await redis.eval_script(script, keys, arguments);
    if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() < 0) {
        service::infra::redis::throwReplyError("expire device connection deadlines", reply);
    }
}

template <typename Redis>
ruvia::task<std::optional<std::int64_t>> nextDeadlineForKey(
    const Redis& redis,
    std::string_view deadlineKey
) {
    const auto entries = co_await redis.zrange_with_scores(deadlineKey, 0, 0);
    if (entries.empty()) {
        co_return std::nullopt;
    }
    co_return service::infra::redis::deadlineScore(entries.front().score());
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

std::optional<std::chrono::milliseconds>
deadlineWait(std::int64_t now, std::optional<std::int64_t> deadline);

enum class ProjectionScope { Device,
                             Protocol };

namespace detail {

void selectPointMetadata(ruvia::db_query_builder<persistence::DeviceLatestValueEntity>& pointsBuilder, const ruvia::db_predicate& selected);

} // namespace detail

template <typename Context>
ruvia::task<void> project(Context& context, ProjectionScope scope, const std::vector<std::string>& ids, bool resetRuntime, bool preserveExisting = false, bool notify = true) {
    if (ids.empty()) {
        co_return;
    }
    using Type = ruvia::db_data_type;
    const auto selected = [&]() {
        using Device = service::device::entities::DeviceEntity;
        if (scope == ProjectionScope::Device) {
            return Device::column<"id">("d").in(ids);
        }
        using Source = service::device::entities::ExternalIoSourceEntity;
        ruvia::db_query sources;
        sources.select(Source::column<"device_id">("s").to_expr())
            .from(Source::table_name(), "s")
            .where(Source::column<"protocol_config_id">("s").in(ids));
        return Device::column<"protocol_config_id">("d").in(ids) || Device::column<"id">("d").in(sources);
    }();
    const auto redisExecutor = redis(context);
    const auto nowMs = co_await service::infra::redis::clockMilliseconds(redisExecutor);
    const auto now = std::to_string(nowMs);
    const auto timeout = ruvia::pg_expr::json_get_text(service::device::entities::DeviceEntity::column<"protocol_params">("d").to_expr(), "online_timeout");
    const auto parsedTimeout = ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ timeout, ruvia::db_expr::value("") }), "^[0-9]{1,8}$"), ruvia::db_expr::least({ ruvia::db_expr::greatest({ (timeout).cast(Type::big_int), ruvia::db_expr::value(std::int64_t{ 1 }) }), ruvia::db_expr::value(std::int64_t{ 31536000 }) }) } });
    auto deviceQueryBuilder = db(context).template repository<service::device::entities::DeviceEntity>().query_builder("d");
    deviceQueryBuilder.select({ { "id", (service::device::entities::DeviceEntity::column<"id">("d").to_expr()).cast(Type::text) }, { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(service::device::entities::DeviceEntity::column<"protocol_params">("d").to_expr(), "device_code"), ruvia::db_expr::value("") }) }, { "online_window_ms", ruvia::db_expr::coalesce({ parsedTimeout, ruvia::db_expr::value(std::int64_t{ 300 }) }) * ruvia::db_expr::value(std::int64_t{ 1000 }) } }).and_where(service::device::entities::DeviceEntity::column<"deleted_at">("d").is_null()).and_where(selected).add_order_by(service::device::entities::DeviceEntity::column<"id">("d").asc());
    const auto devices = co_await deviceQueryBuilder.template get_many<persistence::DeviceMetadata>();
    if (devices.empty()) {
        co_return;
    }

    std::set<std::string, std::less<>> recoveryDeviceIds;
    std::map<std::string_view, std::int64_t, std::less<>> preservedDeadlines;
    if (preserveExisting) {
        auto existencePipeline = redisExecutor.pipeline();
        for (const auto& row : devices) {
            const auto& deviceId = row.template get<"id">();
            existencePipeline.hmget(service::message::telemetry::latestKey(deviceId), "_device_id", "_element_ids");
            existencePipeline.hmget(service::message::telemetry::runtimeKey(deviceId), "device_id", "online_until_ms");
        }
        const auto replies = co_await std::move(existencePipeline).template exec_each<std::vector<std::optional<std::string>>>();
        for (std::size_t index = 0; index < devices.size(); ++index) {
            const auto& deviceId = devices[index].template get<"id">();
            const auto& latest = replies[index * 2];
            const auto& runtime = replies[index * 2 + 1];
            if (latest.at(0) != deviceId || !latest.at(1) || latest[1]->empty() || runtime.at(0) != deviceId) {
                recoveryDeviceIds.emplace(deviceId);
            } else if (runtime.at(1)) {
                const auto deadline = service::utils::parseInt64(std::optional<std::string_view>{ *runtime[1] });
                if (deadline) {
                    preservedDeadlines.emplace(deviceId, *deadline);
                } else {
                    recoveryDeviceIds.emplace(deviceId);
                }
            }
        }
    } else {
        for (const auto& row : devices) {
            recoveryDeviceIds.emplace(row.template get<"id">());
        }
    }

    auto metaPipeline = redisExecutor.pipeline();
    std::map<std::string, std::int64_t, std::less<>> onlineWindows;
    std::map<std::string, std::vector<std::string>, std::less<>> elementIds;
    for (const auto& row : devices) {
        const auto& deviceId = row.template get<"id">();
        const auto& deviceCode = row.template get<"device_code">();
        const auto latestKey = service::message::telemetry::latestKey(deviceId);
        const auto runtimeKey = service::message::telemetry::runtimeKey(deviceId);
        const bool recovering = recoveryDeviceIds.contains(deviceId);
        onlineWindows.insert_or_assign(
            deviceId,
            row.template get<"online_window_ms">()
        );
        elementIds.insert_or_assign(deviceId, std::vector<std::string>{});
        if (recovering) {
            metaPipeline.del(latestKey);
            metaPipeline.del(runtimeKey);
        }
        metaPipeline.hset(latestKey, "_device_id", deviceId, "_device_code", deviceCode, "_updated_at_ms", now);
        metaPipeline.command("HSETNX", latestKey, "_state", stateJson("offline", "no_data", {}, {}, now));
        if (resetRuntime || recovering) {
            metaPipeline.hset(runtimeKey, "device_id", deviceId, "device_code", deviceCode, "updated_at_ms", now, "state", "offline", "state_reason", recovering ? "no_data" : "startup");
        } else {
            metaPipeline.hset(runtimeKey, "device_id", deviceId, "device_code", deviceCode, "updated_at_ms", now);
        }
        if (recovering) {
            metaPipeline.zrem(kOnlineDeadlinesBase, deviceId);
        } else if (const auto deadline = preservedDeadlines.find(deviceId); deadline != preservedDeadlines.end()) {
            metaPipeline.zadd(kOnlineDeadlinesBase, static_cast<double>(deadline->second), deviceId);
        }
    }
    co_await executeProjectionPipeline(std::move(metaPipeline), "project latest metadata");

    auto pointsBuilder = db(context).template repository<service::telemetry::latest::persistence::DeviceLatestValueEntity>().query_builder("numbered");
    detail::selectPointMetadata(pointsBuilder, selected);
    const auto elements = co_await pointsBuilder.template get_many<persistence::PointMetadata>();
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

    for (const auto& row : elements) {
        const auto& deviceId = row.template get<"device_id">();
        elementIds[deviceId].push_back(row.template get<"element_id">());
        if (row.template has_value<"observed_at_ms">()) {
            auto& lastReport = lastReports[deviceId];
            lastReport = (std::max)(lastReport, row.template get<"observed_at_ms">());
        }
    }
    if (!elements.empty()) {
        static const ruvia::redis_script script{ kRefreshElementMetadataScript };
        (void)co_await service::infra::redis::evalShaPipeline(redisExecutor, script, "project latest elements", elements.size(), [&](auto& batch, std::string_view sha, std::size_t index) {
            const auto& row = elements[index];
            const auto key = service::message::telemetry::latestKey(row.template get<"device_id">());
            const std::string_view keys[]{ key };
            const std::string_view args[]{ row.template get<"element_id">(), row.template get<"payload">() };
            batch.eval_sha(sha, keys, args);
        });
    }
    if (!elementIds.empty()) {
        auto pipeline = redisExecutor.pipeline();
        for (const auto& [deviceId, ids] : elementIds) {
            pipeline.hset(service::message::telemetry::latestKey(deviceId), "_element_ids", jsonKeySet(ids));
        }
        (void)co_await std::move(pipeline).template exec_each<std::int64_t>();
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
            reportPipeline.hset(service::message::telemetry::runtimeKey(deviceId), "last_report_at_ms", lastReportText, "online_until_ms", onlineUntilText, "state", state, "state_reason", reason, "updated_at_ms", now);
            reportPipeline.hset(service::message::telemetry::latestKey(deviceId), "_state", stateJson(state, reason, lastReportText, onlineUntilText, now), "_updated_at_ms", now);
            reportPipeline.zadd(kOnlineDeadlinesBase, static_cast<double>(onlineUntil), deviceId);
        }
        (void)co_await std::move(reportPipeline).template exec_each<std::int64_t>();
    }
    if (notify) {
        co_await signalFreshness(redisExecutor, context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels);
        std::vector<std::string> projectedIds;
        projectedIds.reserve(devices.size());
        for (const auto& row : devices) {
            projectedIds.emplace_back(row.template get<"id">());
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

ruvia::task<void> hydrateRecords(ruvia::web_worker_context& context);

ruvia::task<void> hydrate(ruvia::web_worker_context& context);

} // namespace service::telemetry::latest
