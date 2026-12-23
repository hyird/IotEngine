#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::edge::persistence {

RUVIA_DB_ENTITY(
    AcquisitionCalculationEntity,
    "edge_acquisition_calculation",
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }),
    RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(record_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }),
    RUVIA_DB_COLUMN(state, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }),
    RUVIA_DB_COLUMN(segment_samples, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "0" } })
);

RUVIA_DB_ENTITY(
    AcquisitionSegmentEntity,
    "edge_acquisition_segment",
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }),
    RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .primary_key_ = true }),
    RUVIA_DB_COLUMN(record_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(state, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb })
);

RUVIA_DB_ENTITY(AcquisitionSampleEntity, "edge_acquisition_sample", RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(record_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }));

// 以设备和上报 ID 隔离持久分块；动态序号字段与原子完整性检查由 Lua 维护。
inline std::string telemetryUploadKey(std::string_view nodeId, std::string_view deviceId, std::string_view reportId) {
    std::string key{ "iot:edge:telemetry-upload:" };
    key.append(nodeId).append(":").append(deviceId).append(":").append(reportId);
    return key;
}

// KEYS[1] upload record; ARGV: metadata signature, part index, part count, part wire.
// Returns 0 while parts are missing (or after completion), else every part in order.
inline constexpr std::string_view kStoreTelemetryPartScript = R"lua(
if redis.call('HGET', KEYS[1], 'done') then return 0 end
local signature = redis.call('HGET', KEYS[1], 'signature')
if signature and signature ~= ARGV[1] then return redis.error_reply('telemetry part metadata conflict') end
local field = 'part:' .. ARGV[2]
local previous = redis.call('HGET', KEYS[1], field)
if previous and previous ~= ARGV[4] then return redis.error_reply('telemetry part content conflict') end
local bytes = tonumber(redis.call('HGET', KEYS[1], 'bytes') or '0')
if not previous then
    if bytes + #ARGV[4] > 4194304 then return redis.error_reply('telemetry upload size limit') end
    redis.call('HSET', KEYS[1], 'signature', ARGV[1], 'bytes', bytes + #ARGV[4], field, ARGV[4])
end
local parts = {}
for i = 0, tonumber(ARGV[3]) - 1 do
    local part = redis.call('HGET', KEYS[1], 'part:' .. i)
    if not part then return 0 end
    parts[#parts + 1] = part
end
return parts
)lua";

// 未完成分块保持持久化，不靠 TTL 丢弃已确认的数据。业务消息已进入
// 持久队列后才回收分块，保留七天去重回执；重放仍受历史记录幂等约束。
inline constexpr std::string_view kFinishTelemetryUploadScript = R"lua(
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], 'done', '1')
redis.call('EXPIRE', KEYS[1], 604800)
return 1
)lua";

} // namespace service::edge::persistence
