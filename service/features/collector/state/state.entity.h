#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/collector/collector.message.h"
#include "service/common/messaging/stream.h"
#include "service/features/collector/tcp/tcp.types.h"

namespace service::collector {

// 现有 Hash 使用原始键，Redis ORM 的固定键前缀不能直接映射。
struct CollectorWorkerRecord final {
    static constexpr std::string_view storeScript = R"lua(
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], unpack(ARGV, 2))
redis.call('PEXPIRE', KEYS[1], ARGV[1])
return 1
)lua";
    static constexpr std::string_view retainScript = R"lua(
local current = redis.call('HGET', KEYS[1], 'worker_instance_id')
if current == ARGV[2] then return redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
redis.call('HSET', KEYS[1], unpack(ARGV, 3))
redis.call('PEXPIRE', KEYS[1], ARGV[1])
return 1
)lua";
    static constexpr std::string_view eraseScript = R"lua(
if redis.call('HGET', KEYS[1], 'worker_instance_id') ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])
)lua";
    std::size_t workerIndex{};
    std::string version;
    std::string state;
    std::int64_t appliedAtMs{};
    std::string workerInstanceId;

    [[nodiscard]] std::vector<message::StreamField> fields() const {
        return { { "worker_id", std::to_string(workerIndex) }, { "version", version }, { "state", state }, { "applied_at_ms", std::to_string(appliedAtMs) }, { "worker_instance_id", workerInstanceId } };
    }

    static std::string key(std::size_t index, std::string_view instance) {
        return "iot:runtime:collector:" + std::string(instance) + ":" + std::to_string(index);
    }
};

// 状态是 Worker 本地快照，不生成中间 Stream 消息。批次独占编码后的动态字段。
struct CollectorLinkRecord final {
    // 续期只能推进现存目标的活动时间，不能用迟到的快照替换连接状态或复活已删除的目标。
    static constexpr std::string_view retainScript = R"lua(
local owner = redis.call('HGET', KEYS[1], 'worker_instance_id')
if not owner then
    if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
    redis.call('HSET', KEYS[1], unpack(ARGV, 3))
elseif owner ~= ARGV[2] then
    return 0
else
    local updates = {}
    for i = 3, #ARGV, 2 do
        local name = ARGV[i]
        if name == 'last_activity_at_ms' or name:match('^target:.*:last_activity_at_ms$') then
            local last = redis.call('HGET', KEYS[1], name)
            if last and tonumber(last) < tonumber(ARGV[i + 1]) then
                updates[#updates + 1] = name
                updates[#updates + 1] = ARGV[i + 1]
            end
        end
    end
    if #updates > 0 then redis.call('HSET', KEYS[1], unpack(updates)) end
end
return redis.call('PEXPIRE', KEYS[1], ARGV[1])
)lua";

    std::string redisKey;
    std::vector<message::StreamField> fields;

    static CollectorLinkRecord fromState(const LinkState& state, std::string_view instance) {
        CollectorLinkRecord record{ .redisKey = key(state.linkId, state.workerIndex, instance) };
        auto& fields = record.fields;
        fields.reserve(8 + 4 * state.targets.size());
        fields.push_back({ "link_id", state.linkId });
        fields.push_back({ "worker_id", std::to_string(state.workerIndex) });
        fields.push_back({ "state", state.state });
        fields.push_back({ "state_reason", state.reason });
        fields.push_back({ "error", state.error });
        fields.push_back({ "connection_count", std::to_string(state.remoteEndpoints.size()) });
        auto& endpoints = fields.emplace_back(message::StreamField{ "remote_endpoints", {} }).value;
        for (const auto& endpoint : state.remoteEndpoints) {
            if (!endpoints.empty()) {
                endpoints.push_back(',');
            }
            endpoints += endpoint;
        }
        fields.push_back({ "last_activity_at_ms", std::to_string(state.lastActivityAtMs) });
        for (const auto& target : state.targets) {
            const auto prefix = "target:" + target.id + ':';
            fields.push_back({ prefix + "state", target.state });
            fields.push_back({ prefix + "reason", target.reason });
            fields.push_back({ prefix + "error", target.error });
            fields.push_back({ prefix + "last_activity_at_ms", std::to_string(target.lastActivityAtMs) });
        }
        return record;
    }

    static std::string key(std::string_view id, std::size_t index, std::string_view instance) {
        return service::message::collector::linkRuntimePrefix(id) + std::string(instance) + ":" +
            std::to_string(index);
    }
};

// 连接租约独立于遥测活动；断连不撤销仍有效的上报。
struct CollectorDeviceRouteRecord final {
    static constexpr std::string_view bindScript = R"lua(
if redis.call('GET', KEYS[3]) ~= ARGV[6] then return 0 end
local current = redis.call('HMGET', KEYS[1], 'instance_id', 'worker_id', 'worker_instance_id', 'connection_id', 'session_epoch')
if current[1] == ARGV[6] and current[2] == ARGV[3] and current[3] == ARGV[8] and current[4] == ARGV[4]
  and tonumber(current[5] or '0') > tonumber(ARGV[5]) then return 0 end
local previous_worker = current[2] or ''
local previous_instance = current[1] or ''
local previous_connection = current[4] or ''
redis.call('HSET', KEYS[1], 'device_id', ARGV[1], 'device_code', ARGV[2],
  'worker_id', ARGV[3], 'connection_id', ARGV[4], 'session_epoch', ARGV[5],
  'instance_id', ARGV[6], 'link_id', ARGV[7], 'worker_instance_id', ARGV[8])
redis.call('PEXPIRE', KEYS[1], ARGV[9])
local now = redis.call('TIME')
redis.call('ZADD', KEYS[4], tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000) + tonumber(ARGV[9]), ARGV[1])
if previous_connection ~= ARGV[4] then redis.call('PUBLISH', KEYS[2], ARGV[1]) end
return {previous_worker, previous_connection, previous_instance}
)lua";

    static constexpr std::string_view renewScript = R"lua(
local count, ttl = #KEYS - 1, tonumber(ARGV[4])
if count < 1 or count > 128 or #ARGV ~= 5 + count * 3 or not ttl or ttl <= 0 or ttl > 15000 or ttl ~= math.floor(ttl) then
  return redis.error_reply('invalid route renewal')
end
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'zset' then return redis.error_reply('invalid route deadline index') end
local now = redis.call('TIME')
local expires = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000) + ttl
local results, owners, deadlines = {}, {}, {}
for i = 1, count do
  local key, arg = KEYS[i + 1], 3 * i + 3
  results[i] = 0
  if redis.call('PTTL', key) > 0 then
    local route = redis.call('HMGET', key, 'instance_id', 'worker_id', 'worker_instance_id', 'connection_id', 'session_epoch', 'link_id')
    local link = route[6]
    if route[1] == ARGV[1] and route[2] == ARGV[2] and route[3] == ARGV[3] and route[4] == ARGV[arg] and route[5] == ARGV[arg+1] and link then
      if owners[link] == nil then owners[link] = redis.call('GET', ARGV[5] .. link) == ARGV[1] end
      if owners[link] then
        results[i] = 1
        deadlines[#deadlines+1] = expires
        deadlines[#deadlines+1] = ARGV[arg+2]
      end
    end
  end
end
-- No write until all routes and link owner keys have been checked.
if #deadlines > 0 then
  redis.call('ZADD', KEYS[1], unpack(deadlines))
  for i = 1, count do
    if results[i] == 1 then redis.call('PEXPIRE', KEYS[i+1], ttl) end
  end
end
return results
)lua";

    static constexpr std::string_view eraseScript = R"lua(
local route = redis.call('HMGET', KEYS[1], 'instance_id', 'worker_id', 'worker_instance_id', 'connection_id', 'session_epoch')
for index = 1, 5 do if route[index] ~= ARGV[index] then return 0 end end
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[3], ARGV[6])
redis.call('PUBLISH', KEYS[2], ARGV[6])
return 1
)lua";
};

} // namespace service::collector
