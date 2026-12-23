#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>

#include "service/common/collector/collector.message.h"

namespace service::telemetry::latest::persistence {

RUVIA_DB_PROJECTION(DeviceMetadata, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(online_window_ms, std::int64_t));

RUVIA_DB_PROJECTION(PointMetadata, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(value, std::string), RUVIA_DB_COLUMN(access, std::string), RUVIA_DB_COLUMN(dataType, std::string), RUVIA_DB_COLUMN(unit, std::string), RUVIA_DB_COLUMN(visible, bool), RUVIA_DB_COLUMN(quality, std::string), RUVIA_DB_COLUMN(decimals, std::int64_t), RUVIA_DB_COLUMN(group, std::string), RUVIA_DB_COLUMN(encode, std::string), RUVIA_DB_COLUMN(sort, std::int64_t), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(observedAt, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(sequence, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(updatedAt, std::int64_t), RUVIA_DB_COLUMN(source, std::string));

// KEYS: online deadlines, freshness wake channel. Each group of eight ARGV:
// device id, code, protocol, observed ms, source, window ms, sequence, [id, patch, ...].
// The integer reply is a bit mask of touched reports in the original order.
inline constexpr std::string_view kUpdateLatestScript = R"lua(
local encode, decode = cjson.encode, cjson.decode
local function metadata(raw, patch, id, at, seq)
  if raw then
    -- Only our own fixed header and unescaped metadata qualify. The two
    -- comma-space boundaries are outside strings; cjson escapes embedded quotes.
    local old, order, start, kind, name, unit, visible = string.match(raw,
      '^{"observedAt":(%d+),"sequence":"([^"\\]*)", ()"dataType":"([^"\\]*)","name":"([^"\\]*)","unit":"([^"\\]*)","visible":(%a+),')
    if old then
      old = tonumber(old)
      if at < old or (at == old and seq < order) then return end
      if (not patch.t or patch.t == kind or (patch.d and kind ~= '')) and
         (not patch.n or patch.n == name) and (not patch.u or patch.u == unit) and
         (not patch.h or visible == 'false') then
        local stop = string.find(raw, ', "updatedAt":', start, true)
        if stop then return string.sub(raw, start, stop - 1), kind end
      end
    end
  end
  -- Initial, legacy, refreshed or changed metadata: merge from the current
  -- hash, never from a process cache. Retain only the projection's fields.
  local previous = {}
  if raw then
    local ok, value = pcall(decode, raw)
    if ok and type(value) == 'table' then previous = value end
  end
  local old = tonumber(previous.observedAt) or -1
  if at < old or (at == old and seq < tostring(previous.sequence or '')) then return end
  local kind = patch.t or previous.dataType or ''
  if patch.d and type(previous.dataType) == 'string' and previous.dataType ~= '' then
    kind = previous.dataType
  end
  local fixed = encode({
    id = id, access = previous.access == 'rw' and 'rw' or 'ro',
    scale = previous.scale, decimals = previous.decimals, group = previous.group or '',
    encode = previous.encode or '', sort = tonumber(previous.sort) or 0
  })
  return '"dataType":' .. encode(kind) .. ',"name":' .. encode(patch.n or previous.name or id) ..
    ',"unit":' .. encode(patch.u or previous.unit or '') ..
    ',"visible":' .. tostring(not patch.h and previous.visible ~= false) ..
    ',' .. string.sub(fixed, 2, -2), kind
end

local function point_value(patch, kind)
  local value = patch.v
  if patch.x and (value == nil or kind ~= 'BOOL') then value = patch.x end
  if value == nil or value == cjson.null then return '"-"' end
  if kind == 'BOOL' then
    if value == true or value == '1' or value == 'true' then return '"1"' end
    if value == false or value == '0' or value == 'false' then return '"0"' end
  end
  return encode(tostring(value))
end

if #ARGV % 8 ~= 0 or #ARGV > 128 then return redis.error_reply('invalid latest batch') end
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local devices, touched, count = {}, 0, 0
local reserved = {_element_ids = true, _device_id = true, _device_code = true, _state = true, _updated_at_ms = true}
-- Read each device and each distinct field once, including repeated and
-- partial reports. Keep report order within a device for metadata inheritance.
for i = 1, #ARGV, 8 do
  local id = ARGV[i]
  local device = devices[id]
  if device == nil then
    local runtime = 'iot:v2:runtime:device:' .. id
    local state = redis.call('HMGET', runtime, 'device_id', 'last_report_at_ms')
    device = state[1] == id and {
      runtime = runtime, latest = 'iot:v2:device:' .. id .. ':latest',
      last = tonumber(state[2]) or -1, fields = {'_element_ids'}, slots = {}, reports = {}
    } or false
    devices[id] = device
  end
  if device then
    local points = decode(ARGV[i+7])
    local at, window = tonumber(ARGV[i+3]), tonumber(ARGV[i+5])
    count = count + #points / 2
    if not at or not window or (count > 128 and #ARGV > 8) or #points % 2 ~= 0 then
      return redis.error_reply('invalid latest report')
    end
    local report = {i = i, at = at, points = points, changed = at >= device.last}
    device.reports[#device.reports+1] = report
    if report.changed and ARGV[i+4] ~= 'derived' then
      device.last, device.deadline, device.code = at, at + window, ARGV[i+1]
    end
    for j = 1, #points, 2 do
      local field = points[j]
      if not device.slots[field] and not reserved[field] then
        device.fields[#device.fields+1] = field
        device.slots[field] = #device.fields
      end
    end
  end
end

local deadlines, earliest = {}, nil
for id, device in pairs(devices) do
  if device then
    -- Bound Lua unpack's stack without exposing a half-written wide report.
    local old = redis.call('HMGET', device.latest, unpack(device.fields, 1, math.min(256, #device.fields)))
    for start = 257, #device.fields, 256 do
      local chunk = redis.call('HMGET', device.latest, unpack(device.fields, start, math.min(start+255, #device.fields)))
      for i, value in ipairs(chunk) do old[start+i-1] = value end
    end
    local directory = old[1] and decode(old[1])
    if old[1] and type(directory) ~= 'table' then return redis.error_reply('invalid latest point directory') end
    local writes = {}
    device.writes = writes
    local deadline = device.deadline
    if deadline then
      local state, reason = 'online', ''
      if deadline < now then state, reason = 'offline', 'data_stale' end
      device.state, device.reason = state, reason
      local json = encode({state = state, reason = reason, lastReportAt = device.last, onlineUntil = deadline, updatedAt = now})
      writes[1], writes[2], writes[3], writes[4] = '_device_id', id, '_device_code', device.code
      writes[5], writes[6], writes[7], writes[8] = '_state', json, '_updated_at_ms', now
      deadlines[#deadlines+1], deadlines[#deadlines+2] = deadline, id
      if not earliest or deadline < earliest then earliest = deadline end
    end
    local written = #device.reports > 1 and {}
    for _, report in ipairs(device.reports) do
      local i, points = report.i, report.points
      local seq = ARGV[i+6]
      local head = '{"observedAt":' .. report.at .. ',"sequence":' .. encode(seq) .. ', '
      local tail = ', "updatedAt":' .. now .. ',"protocol":' .. encode(ARGV[i+2]) ..
        ',"source":' .. encode(ARGV[i+4]) .. ',"quality":'
      for j = 1, #points, 2 do
        local field, patch = points[j], points[j+1]
        local slot = device.slots[field]
        if slot and (not directory or directory[field] ~= nil) then
          local attrs, kind = metadata(old[slot], patch, field, report.at, seq)
          if attrs then
            local point = head .. attrs .. tail .. (patch.q and encode(patch.q) or '"good"') ..
              ',"value":' .. point_value(patch, kind) .. '}'
            old[slot] = point
            local pos = written and written[slot]
            if not pos then
              pos = #writes + 2
              writes[pos-1] = field
              if written then written[slot] = pos end
            end
            writes[pos] = point
            report.changed = true
          end
        end
      end
      if report.changed then touched = touched + 2 ^ ((i-1)/8) end
    end
  end
end

-- Complete all reads (including key type checks) and encoding before writing.
local wake = false
if earliest then
  local current = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  wake = #current == 0 or earliest < tonumber(current[2])
end
for _, device in pairs(devices) do
  if device then
    if device.deadline then
      redis.call('HSET', device.runtime, 'device_code', device.code,
        'last_report_at_ms', device.last, 'online_until_ms', device.deadline,
        'state', device.state, 'state_reason', device.reason, 'updated_at_ms', now)
    end
    for start = 1, #device.writes, 512 do
      redis.call('HSET', device.latest, unpack(device.writes, start, math.min(start+511, #device.writes)))
    end
  end
end
if earliest then redis.call('ZADD', KEYS[1], unpack(deadlines)) end
if wake then redis.call('PUBLISH', KEYS[2], '1') end
return touched
)lua";

// 元数据刷新期间仍可收到上报。Lua 只做原文比较和写入，避免 cjson 对旧点值做 double 往返。
inline constexpr std::string_view kRefreshElementMetadataScript = R"lua(
local current = redis.call('HGET', KEYS[1], ARGV[1]) or ''
if current ~= ARGV[2] then return current end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
return 1
)lua";

// 连接截止索引只保存设备 ID 与 Redis 时钟截止值；跨键 TTL 检查及
// 到期认领需要 Lua，ORM 无法原子认领索引并发布一次状态变化。
struct DeviceConnectionDeadline final {
    static std::string key() {
        return std::string(service::message::collector::kConnectionDeadlinesKey);
    }

    static constexpr std::string_view eraseScript = R"lua(
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
)lua";

    static constexpr std::string_view expireScript = R"lua(
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 1000)
local expired = {}
for _, device_id in ipairs(due) do
  local ttl = redis.call('PTTL', ARGV[1] .. device_id)
  if ttl > 0 then
    redis.call('ZADD', KEYS[1], now + ttl, device_id)
  elseif redis.call('ZREM', KEYS[1], device_id) == 1 then
    expired[#expired + 1] = device_id
  end
end
if #expired > 0 then
  redis.call('PUBLISH', KEYS[2], table.concat(expired, ','))
end
return #expired
)lua";
};

RUVIA_DB_ENTITY(DeviceLatestValueEntity, "device_latest_value", RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(element_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .primary_key_ = true }), RUVIA_DB_COLUMN(value, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(observed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz }), RUVIA_DB_COLUMN(record_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(sequence, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .default_expression_ = ruvia::fixed_string{ "''::text" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

} // namespace service::telemetry::latest::persistence
