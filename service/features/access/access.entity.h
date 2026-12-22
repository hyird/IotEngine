#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>
#include <ruvia/redis_executor.h>

#include "service/common/access.entity.h"
#include "service/common/message_access.h"
#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/features/access/access.types.h"
#include "service/utils/json.h"
#include "service/utils/number.h"

namespace service::access::persistence {

// 访问会话投影激活：KEYS[1]=当前版本指针，KEYS[2]=新版本 Hash；ARGV[1]=新版本，ARGV[2]=版本键前缀，
// ARGV[3..5]=旧版本保留秒数、读库前的版本、预期字段数。并发替换时丢弃候选并重新读库。
inline constexpr std::string_view kSessionActivateScript = R"lua(
local previous = redis.call('GET', KEYS[1])
if (previous or '') ~= ARGV[4] then return false end
if redis.call('HLEN', KEYS[2]) ~= tonumber(ARGV[5]) then return redis.error_reply('incomplete session snapshot') end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('PERSIST', KEYS[2])
if previous and previous ~= ARGV[1] then
  redis.call('EXPIRE', ARGV[2] .. previous, ARGV[3])
end
return previous or ''
)lua";

// 原事件可能在结果落地后、ACK 前重放。已持久排期的目标只由认领者发送；缺失条目的
// 孤立分数不能当成排期成功。KEYS：进度、排期；ARGV：条目前缀、事件前缀、目标列表。
inline constexpr std::string_view kInitialTargetsScript = R"lua(
local indexes = {}
for i = 3, #ARGV do
  local target = ARGV[i]
  local id = ARGV[2] .. target
  if redis.call('HEXISTS', KEYS[1], target) == 0 and
      (not redis.call('ZSCORE', KEYS[2], id) or redis.call('HGET', ARGV[1] .. id, 'target_id') ~= target) then
    indexes[#indexes + 1] = i - 3
  end
end
return indexes
)lua";

// 一次写入投递结果及其后继状态（成功进度或重试），调用方收到成功答复后才可 ACK 原事件。
// KEYS：结果流、进度 Hash、结果通知频道、排期 ZSet、重试 Hash、截止通知频道。
// ARGV：目标、流容量、保留秒数、是否成功、重试 ID、认领令牌（首次为空）、退避毫秒、
// 事件 ID、发生时间、结果字段对。重试复用原始快照和 TTL，不重复存储凭据。
inline constexpr std::string_view kDeliveryResultScript = R"lua(
local function check(key, expected)
  local kind = redis.call('TYPE', key).ok
  if kind ~= 'none' and kind ~= expected then error('unexpected delivery key type: expected ' .. expected) end
  return kind == expected
end
local function positive(value)
  return value and value:match('^[1-9]%d*$') and tonumber(value) <= 2147483647
end
if #KEYS ~= 6 or #ARGV < 11 or #ARGV % 2 ~= 1 or ARGV[1] == '' or not positive(ARGV[2])
    or not positive(ARGV[3]) or (ARGV[4] ~= '0' and ARGV[4] ~= '1') or ARGV[5] == ''
    or not positive(ARGV[7]) or ARGV[8] == '' then
  return redis.error_reply('invalid delivery arguments')
end
check(KEYS[1], 'stream')
check(KEYS[2], 'hash')
check(KEYS[4], 'zset')
local hasEntry = check(KEYS[5], 'hash')
local target, id, token = ARGV[1], ARGV[5], ARGV[6]
local success = ARGV[4] == '1'
if redis.call('HEXISTS', KEYS[2], target) ~= 0 then return false end
local now
if not success or token ~= '' then
  local clock = redis.call('TIME')
  now = clock[1] * 1000 + math.floor(clock[2] / 1000)
end
local lease = redis.call('ZSCORE', KEYS[4], id)
local attempts = 1
if token ~= '' then
  if not lease or tonumber(lease) <= now or redis.call('HGET', KEYS[5], 'claim_token') ~= token then return false end
  local previous = redis.call('HGET', KEYS[5], 'attempts')
  if not positive(previous) then return redis.error_reply('invalid retry attempts') end
  attempts = tonumber(previous) + 1
elseif hasEntry then
  if lease then return false end
  -- 恢复旧写入曾留下的孤立 Hash，不能将它视为已成功排期。
  if redis.call('HGET', KEYS[5], 'target_id') ~= target or redis.call('HGET', KEYS[5], 'event_id') ~= ARGV[8] then
    return redis.error_reply('invalid orphan retry')
  end
end
local fields = {}
for index = 10, #ARGV, 2 do fields[ARGV[index]] = ARGV[index + 1] end
if not fields.event_type or not fields.access_key_id or not fields.device_id or not fields.device_code
    or not fields.request_payload or id ~= fields.event_type .. ':' .. ARGV[8] .. ':' .. target then
  return redis.error_reply('invalid delivery fields')
end
local changesQueue = not success or lease or hasEntry
local before = changesQueue and redis.call('ZRANGE', KEYS[4], 0, 0, 'WITHSCORES')[2]
local result = redis.call('XADD', KEYS[1], 'MAXLEN', '~', ARGV[2], '*', unpack(ARGV, 10))
if success then
  redis.call('HSET', KEYS[2], target, '1')
  redis.call('EXPIRE', KEYS[2], ARGV[3])
  if changesQueue then
    redis.call('DEL', KEYS[5])
    redis.call('ZREM', KEYS[4], id)
  end
else
  if token == '' then
    local ttl = redis.call('PTTL', KEYS[5])
    redis.call('HSET', KEYS[5], 'target_id', target, 'access_key_id', fields.access_key_id,
        'event_id', ARGV[8], 'event_type', fields.event_type, 'device_id', fields.device_id,
        'device_code', fields.device_code, 'occurred_at', ARGV[9], 'body', fields.request_payload, 'attempts', attempts)
    if ttl < 0 then redis.call('EXPIRE', KEYS[5], ARGV[3]) end
  else
    redis.call('HSET', KEYS[5], 'attempts', attempts)
    redis.call('HDEL', KEYS[5], 'claim_token')
  end
  redis.call('ZADD', KEYS[4], now + tonumber(ARGV[7]), id)
end
if changesQueue then
  local after = redis.call('ZRANGE', KEYS[4], 0, 0, 'WITHSCORES')[2]
  if before ~= after then redis.call('PUBLISH', KEYS[6], after or '') end
end
redis.call('PUBLISH', KEYS[3], result)
return result
)lua";

using service::common::entities::OpenAccessKeyDeviceEntity;
using service::common::entities::OpenAccessKeyEntity;
using service::common::entities::OpenAccessLogEntity;
using service::common::entities::OpenMqttEntity;
using service::common::entities::OpenWebhookEntity;

RUVIA_DB_PROJECTION(SessionSnapshot, RUVIA_DB_COLUMN(access_key_hash, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(expires_at_ms, std::string), RUVIA_DB_COLUMN(scopes, std::string), RUVIA_DB_COLUMN(device_ids, std::string));

RUVIA_DB_PROJECTION(DeliveryTarget, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(device_name, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(access_key_id, std::string), RUVIA_DB_COLUMN(url, std::string), RUVIA_DB_COLUMN(secret, std::string), RUVIA_DB_COLUMN(headers, std::string), RUVIA_DB_COLUMN(timeout_seconds, std::int64_t), RUVIA_DB_COLUMN(skip_tls_verify, bool), RUVIA_DB_COLUMN(expires_at_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(event_type, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(username, std::string), RUVIA_DB_COLUMN(password, std::string));

// 排期与租约统一使用 Redis 时钟。先读完整批次，避免较晚的错误类型导致前面的条目被部分认领。
// KEYS：排期、截止通知频道；ARGV：租约毫秒、批量、条目前缀、本次令牌。返回认领项与最近等待毫秒。
inline constexpr std::string_view kClaimRetryScript = R"lua(
local lease, limit = tonumber(ARGV[1]), tonumber(ARGV[2])
if #KEYS ~= 2 or #ARGV ~= 4 or not lease or lease < 1 or lease > 2147483647 or lease ~= math.floor(lease)
    or not limit or limit < 1 or limit > 100 or limit ~= math.floor(limit) or ARGV[3] == '' or ARGV[4] == '' then
  return redis.error_reply('invalid retry claim arguments')
end
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, limit)
local claimed, expired = {}, {}
for _, id in ipairs(due) do
  local fields = redis.call('HGETALL', ARGV[3] .. id)
  if #fields == 0 then
    expired[#expired + 1] = id
  else
    claimed[#claimed + 1] = {id, fields}
  end
end
local before = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2]
for _, id in ipairs(expired) do redis.call('ZREM', KEYS[1], id) end
for _, entry in ipairs(claimed) do
  redis.call('HSET', ARGV[3] .. entry[1], 'claim_token', ARGV[4])
  redis.call('ZADD', KEYS[1], now + lease, entry[1])
end
local after = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2]
if before ~= after then redis.call('PUBLISH', KEYS[2], after or '') end
return {claimed, after and math.max(0, tonumber(after) - now) or false}
)lua";

// 查库期间可能已过租约。仅当前认领者可发送或清理已完成、已撤权的任务。
// KEYS：排期、条目、进度、截止通知频道；ARGV：重试 ID、认领令牌、目标、是否仍授权。
inline constexpr std::string_view kPrepareRetryScript = R"lua(
if #KEYS ~= 4 or #ARGV ~= 4 or ARGV[1] == '' or ARGV[2] == '' or ARGV[3] == ''
    or (ARGV[4] ~= '1' and ARGV[4] ~= '0') then return redis.error_reply('invalid retry arguments') end
local lease = redis.call('ZSCORE', KEYS[1], ARGV[1])
local token = redis.call('HGET', KEYS[2], 'claim_token')
local completed = redis.call('HEXISTS', KEYS[3], ARGV[3])
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
if not lease or tonumber(lease) <= now or token ~= ARGV[2] then return 0 end
if ARGV[4] == '1' and completed == 0 then return 1 end
local before = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2]
redis.call('DEL', KEYS[2])
redis.call('ZREM', KEYS[1], ARGV[1])
local after = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2]
if before ~= after then redis.call('PUBLISH', KEYS[4], after or '') end
return 0
)lua";

} // namespace service::access::persistence

namespace service::access::delivery {

// Existing Hash stores completed target IDs as dynamic fields, with value 1.
// Ruvia Redis ORM cannot map this key format and dynamic fields; the result message
// and progress must be written atomically by the same Lua operation.
inline std::string deliveryProgressKey(std::string_view eventType, std::string_view eventId) {
    return "iot:open-access:delivery-progress:" + std::string(eventType) + ":" + std::string(eventId);
}

// 投递重试条目：键与字段为固定契约，原子入队、认领与排期由 persistence 中的 Lua 维护。
struct DeliveryRetryRecord final {
    static constexpr std::string_view kScheduleKey{ "iot:open-access:retry:schedule" };
    static constexpr std::string_view kEntryPrefix{ "iot:open-access:retry:entry:" };

    std::string id;
    std::string targetId;
    std::string accessKeyId;
    std::int64_t attempts{ 0 };
    Delivery delivery;

    static std::string retryId(std::string_view eventType, std::string_view eventId, std::string_view targetId) {
        return std::string(eventType) + ":" + std::string(eventId) + ":" + std::string(targetId);
    }

    static std::string entryKey(std::string_view id) { return std::string(kEntryPrefix) + std::string(id); }

    static DeliveryRetryRecord decode(std::string id, const ruvia::redis_value& fields) {
        if (fields.kind() != ruvia::redis_value::kind_type::array || fields.array().size() % 2 != 0) {
            throw std::runtime_error("read delivery retry: expected field pairs");
        }
        DeliveryRetryRecord record;
        record.id = std::move(id);
        const auto& values = fields.array();
        for (std::size_t index = 0; index < values.size(); index += 2) {
            if (!values[index].is_string() ||
                !values[index + 1].is_string()) {
                throw std::runtime_error("read delivery retry: non-string field");
            }
            const auto name = values[index].string();
            std::string value(values[index + 1].string());
            if (name == "target_id") {
                record.targetId = std::move(value);
            } else if (name == "access_key_id") {
                record.accessKeyId = std::move(value);
            } else if (name == "attempts") {
                record.attempts = service::utils::parseInt64(std::optional<std::string_view>(value)).value_or(0);
            } else if (name == "event_id") {
                record.delivery.id = std::move(value);
            } else if (name == "event_type") {
                record.delivery.eventType = std::move(value);
            } else if (name == "device_id") {
                record.delivery.deviceId = std::move(value);
            } else if (name == "device_code") {
                record.delivery.deviceCode = std::move(value);
            } else if (name == "occurred_at") {
                record.delivery.occurredAt = std::move(value);
            } else if (name == "body") {
                record.delivery.body = std::move(value);
            }
        }
        if (record.targetId.empty() || record.delivery.id.empty() || !message::supportedEvent(record.delivery.eventType) ||
            record.id != retryId(record.delivery.eventType, record.delivery.id, record.targetId) ||
            record.attempts <= 0 || record.attempts > 2147483647) {
            throw std::runtime_error("read delivery retry: invalid target, event or attempts");
        }
        return record;
    }
};

// Existing telemetry Hash uses dynamic point fields and JSON values. Redis ORM
// cannot map this fixed key format and heterogeneous fields. Preserve missing
// configuration, null values, and malformed-field handling when decoding.
struct LatestValuesRecord final {
    struct Point final {
        std::int64_t sort{ 0 };
        std::int64_t observedAt{ 0 };
        std::string id;
        std::string name;
        std::string value{ "null" };
        std::string unit;
        std::string dataType;
        std::string encode;
        std::string access{ "ro" };
    };

    std::set<std::string, std::less<>> configured;
    std::map<std::string, Point, std::less<>> latest;
    bool hasConfigured{};

    static LatestValuesRecord decode(std::span<const ruvia::redis_key_value> entries) {
        LatestValuesRecord record;
        auto& configured = record.configured;
        auto& latest = record.latest;
        auto& hasConfigured = record.hasConfigured;
        for (const auto& entry : entries) {
            const auto field = entry.key();
            const auto raw = entry.value();
            if (field == "_element_ids") {
                hasConfigured = true;
                const auto parsedValue = ruvia::json_value::parse(raw);
                if (!parsedValue.has_value()) {
                    throw std::invalid_argument("invalid latest values configuration");
                }
                const auto& parsed = parsedValue.value();
                if (parsed.is_object()) {
                    (void)parsed.for_each_field(
                        [&](std::string_view name, const ruvia::json_value&) {
                            if (!name.empty()) {
                                configured.emplace(name);
                            }
                            return true;
                        }
                    );
                }
                continue;
            }
            if (field.empty() || field.front() == '_') {
                continue;
            }
            const auto parsedValue = ruvia::json_value::parse(raw);
            if (!parsedValue.has_value()) {
                throw std::invalid_argument("invalid latest point value");
            }
            const auto& parsed = parsedValue.value();
            if (!parsed.is_object()) {
                continue;
            }
            Point point;
            point.id.assign(field);
            if (const auto value = parsed.get<ruvia::model_string>("id").take_value()) {
                point.id.assign(value->view());
            }
            point.name = point.id;
            if (const auto value = parsed.get<ruvia::model_string>("name").take_value()) {
                point.name.assign(value->view());
            }
            if (const auto value = parsed.get<ruvia::model_string>("unit").take_value()) {
                point.unit.assign(value->view());
            }
            if (const auto value = parsed.get<ruvia::model_string>("dataType").take_value()) {
                point.dataType.assign(value->view());
            }
            if (const auto value = parsed.get<ruvia::model_string>("encode").take_value()) {
                point.encode.assign(value->view());
            }
            if (const auto value = parsed.get<std::int64_t>("sort").take_value()) {
                point.sort = *value;
            }
            if (const auto value = parsed.get<std::int64_t>("observedAt").take_value()) {
                point.observedAt = *value;
            }
            if (const auto value = parsed.get<ruvia::json_value>("value").take_value()) {
                point.value = service::message::telemetry::canonicalPointJson(
                    value->view(),
                    point.dataType
                );
            }
            if (const auto value = parsed.get<ruvia::model_string>("access").take_value(); value && value->view() == "rw") {
                point.access = "rw";
            }
            latest.insert_or_assign(point.id, std::move(point));
        }
        return record;
    }
};

} // namespace service::access::delivery
