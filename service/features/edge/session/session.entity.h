#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/decimal_text.h>
#include <ruvia/model_scalars.h>

#include "service/common/edge/edge.message.h"

namespace service::edge::session_state {

// 租约固定为 930s；新建和续约不会把已有的最近截止时间提前。
// KEYS: session key, kDeadlines, edge topic channel. ARGV: session value, node id.
inline constexpr std::string_view kClaimScript = R"lua(
local now=redis.call('TIME')
redis.call('SET',KEYS[1],ARGV[1],'EX',930)
redis.call('ZADD',KEYS[2],now[1]*1000+math.floor(now[2]/1000)+930000,KEYS[1])
redis.call('PUBLISH',KEYS[1],'')
redis.call('PUBLISH',KEYS[3],ARGV[2])
return 1
)lua";
inline constexpr std::string_view kRefreshScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end
local now=redis.call('TIME')
redis.call('EXPIRE',KEYS[1],930)
redis.call('ZADD',KEYS[2],now[1]*1000+math.floor(now[2]/1000)+930000,KEYS[1])
return 1
)lua";
inline constexpr std::string_view kReleaseScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('DEL',KEYS[1])
redis.call('ZREM',KEYS[2],KEYS[1])
redis.call('PUBLISH',KEYS[1],'')
redis.call('PUBLISH',KEYS[3],ARGV[2])
return 1
)lua";
// 归属进程异常退出后，仍需补发一次离线变化。返回距最近截止的毫秒数，空集合返回 -1。
// KEYS: kDeadlines, edge topic channel. ARGV: session key prefix.
inline constexpr std::string_view kExpireScript = R"lua(
local time=redis.call('TIME')
local now=time[1]*1000+math.floor(time[2]/1000)
local due=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',now,'LIMIT',0,256)
local expired={}
for _,key in ipairs(due) do
 local ttl=redis.call('PTTL',key)
 if ttl == -2 then
  if redis.call('ZREM',KEYS[1],key) == 1 then
   redis.call('PUBLISH',key,'')
   expired[#expired+1]=string.sub(key,#ARGV[1]+1)
  end
 elseif ttl >= 0 then
  redis.call('ZADD',KEYS[1],now+ttl+1,key)
 else
  redis.call('ZREM',KEYS[1],key)
 end
end
if #expired > 0 then
 redis.call('PUBLISH',KEYS[2],table.concat(expired,','))
end
local first=redis.call('ZRANGE',KEYS[1],0,0,'WITHSCORES')
if #first == 0 then return -1 end
return math.max(0,tonumber(first[2])-now)
)lua";

// 普通任务和 VPN 保留原有的最近 100 条；入队和裁剪之间不再有中断窗口。
inline constexpr std::string_view kEnqueueScript = R"lua(
local count=redis.call('RPUSH',KEYS[1],ARGV[1])
if count > 100 then redis.call('LTRIM',KEYS[1],-100,-1) end
return count
)lua";

// Redis String service::message::edge::sessionKey 存储 epoch 与连接所属 Worker；
// 有序集合维护过期索引。固定 Hash ORM 无法映射该字符串格式及跨键原子更新，service 使用以下映射。
inline constexpr std::string_view kDeadlines = "iot:edge:session-deadlines";

struct State final {
    std::uint64_t epoch{};
    std::size_t workerIndex{};
    std::string instanceId;
};

inline std::string value(std::uint64_t epoch, std::size_t workerIndex, std::string_view instance) {
    std::string output;
    output.reserve(ruvia::decimal_size(epoch) + ruvia::decimal_size(workerIndex) + 2 + instance.size());
    ruvia::append_decimal(output, epoch);
    output.push_back('|');
    ruvia::append_decimal(output, workerIndex);
    output.push_back('|');
    output.append(instance);
    return output;
}

inline std::optional<State> parse(std::string_view state) {
    const auto firstSeparator = state.find('|');
    if (firstSeparator == std::string_view::npos) {
        return std::nullopt;
    }
    const auto secondSeparator = state.find('|', firstSeparator + 1);
    if (secondSeparator == std::string_view::npos) {
        return std::nullopt;
    }
    const auto epoch = ruvia::parse_integer<std::uint64_t>(state.substr(0, firstSeparator));
    const auto worker = ruvia::parse_integer<std::size_t>(state.substr(firstSeparator + 1, secondSeparator - firstSeparator - 1));
    const auto instance = state.substr(secondSeparator + 1);
    if (!epoch || !worker || !ruvia::uuid::try_parse(instance)) {
        return std::nullopt;
    }
    return State{ *epoch, *worker, std::string(instance) };
}

inline std::optional<std::size_t> workerIndex(std::string_view state) {
    const auto parsed = parse(state);
    return parsed ? std::optional<std::size_t>(parsed->workerIndex) : std::nullopt;
}

} // namespace service::edge::session_state
