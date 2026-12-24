#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>
#include <ruvia/redis_executor.h>

#include "service/common/access/access.message.h"
#include "service/features/open_access/access.types.h"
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
// 孤立分数不能当成排期成功。KEYS：排期、各事件进度；ARGV：条目前缀、每事件的
// (事件前缀、目标数、目标列表)。逐事件返回局部下标或错误；损坏的进度只阻塞该设备。
inline constexpr std::string_view kInitialTargetsScript = R"lua(
local function pending(progress, prefix, first, count)
  local done = redis.call('HMGET', progress, unpack(ARGV, first, first + count - 1))
  local ids, indexes = {}, {}
  for i = 1, count do
    if not done[i] then
      ids[#ids + 1] = prefix .. ARGV[first + i - 1]
      indexes[#indexes + 1] = i - 1
    end
  end
  if #ids == 0 then return indexes end
  local scores = redis.call('ZMSCORE', KEYS[1], unpack(ids))
  local targets = {}
  for i, id in ipairs(ids) do
    local index = indexes[i]
    if not scores[i] or redis.call('HGET', ARGV[1] .. id, 'target_id') ~= ARGV[first + index] then
      targets[#targets + 1] = index
    end
  end
  return targets
end
local result, offset = {}, 2
for i = 2, #KEYS do
  local count = tonumber(ARGV[offset + 1])
  if not count or count < 1 or count ~= math.floor(count) or offset + count + 1 > #ARGV then
    return redis.error_reply('invalid initial target batch')
  end
  local ok, value = pcall(pending, KEYS[i], ARGV[offset], offset + 2, count)
  result[i - 1] = ok and value or (type(value) == 'table' and value.err or tostring(value))
  offset = offset + count + 2
end
if offset ~= #ARGV + 1 then return redis.error_reply('invalid initial target batch') end
return result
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
local attempts, owner = 1, nil
if token ~= '' then
  if not lease or tonumber(lease) <= now then return false end
  owner = redis.call('HMGET', KEYS[5], 'claim_token', 'attempts', 'target_kind', 'access_key_id')
  if owner[1] ~= token then return false end
  if not positive(owner[2]) then return redis.error_reply('invalid retry attempts') end
  attempts = tonumber(owner[2]) + 1
elseif hasEntry then
  if lease then return false end
  -- 恢复旧写入曾留下的孤立 Hash，不能将它视为已成功排期。
  local orphan = redis.call('HMGET', KEYS[5], 'target_id', 'event_id')
  if orphan[1] ~= target or orphan[2] ~= ARGV[8] then
    return redis.error_reply('invalid orphan retry')
  end
end
local fields = {}
for index = 10, #ARGV, 2 do fields[ARGV[index]] = ARGV[index + 1] end
if fields.target_id ~= target or (fields.target_kind ~= 'webhook' and fields.target_kind ~= 'mqtt')
    or not fields.event_type or not fields.access_key_id or fields.access_key_id == '' or not fields.device_id
    or not fields.device_code or not fields.request_payload or id ~= fields.event_type .. ':' .. ARGV[8] .. ':' .. target then
  return redis.error_reply('invalid delivery fields')
end
if owner and (owner[3] ~= fields.target_kind or owner[4] ~= fields.access_key_id) then
  return redis.error_reply('invalid delivery retry owner')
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
    redis.call('HSET', KEYS[5], 'target_id', target, 'target_kind', fields.target_kind, 'access_key_id', fields.access_key_id,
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

RUVIA_DB_PROJECTION(SessionSnapshot, RUVIA_DB_COLUMN(access_key_hash, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(expires_at_ms, std::string), RUVIA_DB_COLUMN(scopes, std::string), RUVIA_DB_COLUMN(device_ids, std::string));

RUVIA_DB_PROJECTION(DeliveryTarget, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(device_name, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(access_key_id, std::string), RUVIA_DB_COLUMN(kind, std::string), RUVIA_DB_COLUMN(url, std::string), RUVIA_DB_COLUMN(secret, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(headers, std::string), RUVIA_DB_COLUMN(timeout_seconds, std::int64_t), RUVIA_DB_COLUMN(skip_tls_verify, bool), RUVIA_DB_COLUMN(expires_at_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(event_types, std::string), RUVIA_DB_COLUMN(scopes, std::string), RUVIA_DB_COLUMN(username, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(password, std::string, ruvia::db_column_options{ .nullable_ = true }));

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
if #expired > 0 then redis.call('ZREM', KEYS[1], unpack(expired)) end
local leases = {}
for _, entry in ipairs(claimed) do
  redis.call('HSET', ARGV[3] .. entry[1], 'claim_token', ARGV[4])
  leases[#leases + 1] = now + lease
  leases[#leases + 1] = entry[1]
end
if #leases > 0 then redis.call('ZADD', KEYS[1], unpack(leases)) end
local after = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2]
if before ~= after then redis.call('PUBLISH', KEYS[2], after or '') end
return {claimed, after and math.max(0, tonumber(after) - now) or false}
)lua";

// 查库期间可能已过租约。仅当前认领者可发送或清理已完成、已撤权的任务。
// KEYS：排期、截止通知频道、各项的 (条目、进度)；ARGV：认领令牌、各项的 (重试 ID、目标、是否仍授权)。
inline constexpr std::string_view kPrepareRetryScript = R"lua(
local count = (#KEYS - 2) / 2
if count < 1 or count > 100 or count ~= math.floor(count) or #ARGV ~= 1 + 3 * count or ARGV[1] == '' then
  return redis.error_reply('invalid retry arguments')
end
local ids = {}
for i = 1, count do
  local id, target, allowed = ARGV[3*i - 1], ARGV[3*i], ARGV[3*i + 1]
  if id == '' or target == '' or (allowed ~= '1' and allowed ~= '0') then
    return redis.error_reply('invalid retry arguments')
  end
  ids[i] = id
end
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local leases = redis.call('ZMSCORE', KEYS[1], unpack(ids))
local result, entries, removed = {}, {}, {}
local function prepare(i)
  local entry, progress = KEYS[2*i + 1], KEYS[2*i + 2]
  if not leases[i] or tonumber(leases[i]) <= now or redis.call('HGET', entry, 'claim_token') ~= ARGV[1] then return 0 end
  if ARGV[3*i + 1] == '1' and redis.call('HEXISTS', progress, ARGV[3*i]) == 0 then return 1 end
  entries[#entries + 1] = entry
  removed[#removed + 1] = ids[i]
  return 0
end
for i = 1, count do
  local ok, value = pcall(prepare, i)
  result[i] = ok and value or (type(value) == 'table' and value.err or tostring(value))
end
if #removed > 0 then
  local before = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2]
  redis.call('DEL', unpack(entries))
  redis.call('ZREM', KEYS[1], unpack(removed))
  local after = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')[2]
  if before ~= after then redis.call('PUBLISH', KEYS[2], after or '') end
end
return result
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
    std::string targetKind;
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
            } else if (name == "target_kind") {
                record.targetKind = std::move(value);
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
        if (record.targetId.empty() || (record.targetKind != "webhook" && record.targetKind != "mqtt") || record.accessKeyId.empty() ||
            record.delivery.id.empty() || !message::supportedEvent(record.delivery.eventType) ||
            record.id != retryId(record.delivery.eventType, record.delivery.id, record.targetId) ||
            record.attempts <= 0 || record.attempts > 2147483647) {
            throw std::runtime_error("read delivery retry: invalid target, event or attempts");
        }
        return record;
    }
};

} // namespace service::access::delivery
