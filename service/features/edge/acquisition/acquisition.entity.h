#pragma once

#include <string>
#include <string_view>

namespace service::edge::persistence {

// 以设备和上报 ID 隔离持久分块；动态序号字段与原子完整性检查由 Lua 维护。
inline std::string telemetryUploadKey(std::string_view nodeId, std::string_view deviceId, std::string_view reportId) {
    std::string key{ "iot:edge:telemetry-upload:" };
    key.append(nodeId).append(":").append(deviceId).append(":").append(reportId);
    return key;
}

// KEYS[1] upload record; ARGV: metadata signature, part index, part count, part wire.
// Returns 0 while parts are missing (or after completion), -1 when the part contradicts
// the stored upload or exceeds its size limit, else every part in order.
inline constexpr std::string_view kStoreTelemetryPartScript = R"lua(
if redis.call('HGET', KEYS[1], 'done') or redis.call('HGET', KEYS[1], 'discarded') then return 0 end
local signature = redis.call('HGET', KEYS[1], 'signature')
if signature and signature ~= ARGV[1] then return -1 end
local field = 'part:' .. ARGV[2]
local previous = redis.call('HGET', KEYS[1], field)
if previous and previous ~= ARGV[4] then return -1 end
local bytes = tonumber(redis.call('HGET', KEYS[1], 'bytes') or '0')
if not previous then
    if bytes + #ARGV[4] > 4194304 then return -1 end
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

// 未完成分块不设 TTL。样本提交或整条记录确定无效后，保留七天去重回执。
// ARGV[1] 区分已提交的 done 和协议无效的 discarded。
inline constexpr std::string_view kFinishTelemetryUploadScript = R"lua(
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], ARGV[1], '1')
redis.call('EXPIRE', KEYS[1], 604800)
return 1
)lua";

} // namespace service::edge::persistence
