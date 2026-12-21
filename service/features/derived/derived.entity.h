#pragma once

#include <span>
#include <string>
#include <string_view>

#include "service/utils/crypto.h"

namespace service::derived {

// 状态与派生样本同一事务提交；重试不会重复计入样本，下游按不可变消息 ID 去重。
// KEYS: 状态、样本流、样本输入频道，以及可选复制回执。
inline constexpr std::string_view kStateTransitionScript = R"lua(
local current=redis.call('GET',KEYS[1]) or ''
if #KEYS>3 and redis.call('EXISTS',KEYS[4])==1 then return 2 end
if current~=ARGV[1] then return 0 end
local kind=redis.call('TYPE',KEYS[2]).ok
if kind~='none' and kind~='stream' then return redis.error_reply('derived output must be a stream') end
if ARGV[3]=='1' then
 local fields={'*'}
 for i=4,#ARGV do fields[#fields+1]=ARGV[i] end
 local id=redis.call('XADD',KEYS[2],unpack(fields))
 redis.call('PUBLISH',KEYS[3],id)
end
redis.call('SET',KEYS[1],ARGV[2],'EX',172800)
if #KEYS>3 then redis.call('SET',KEYS[4],'1','EX',604800) end
return 1
)lua";

// 跨来源的原始采样和设备派生结果使用各自的时间及身份，但必须与状态原子提交。
inline constexpr std::string_view kMultiSourceTransitionScript = R"lua(
local current=redis.call('GET',KEYS[1]) or ''
if #KEYS>3 and redis.call('EXISTS',KEYS[4])==1 then return 2 end
if current~=ARGV[1] then return 0 end
local kind=redis.call('TYPE',KEYS[2]).ok
if kind~='none' and kind~='stream' then return redis.error_reply('derived output must be a stream') end
local cursor=4
for n=1,tonumber(ARGV[3]) do
 local size=tonumber(ARGV[cursor]); cursor=cursor+1
 local fields={'*'}
 for i=1,size do fields[#fields+1]=ARGV[cursor]; cursor=cursor+1 end
 local id=redis.call('XADD',KEYS[2],unpack(fields))
 redis.call('PUBLISH',KEYS[3],id)
end
redis.call('SET',KEYS[1],ARGV[2],'EX',172800)
if #KEYS>3 then redis.call('SET',KEYS[4],'1','EX',604800) end
return 1
)lua";

// Dynamic device/configuration keys and a CAS transition are not expressible by
// Redis ORM. The stored value is the complete bounded calculation state.
struct StateRecord final {
    static std::string key(std::string_view deviceId, std::string_view configuration, std::span<const std::string_view> sources = {}, std::string_view snapshotDigest = {}) {
        // 时间基准升级后不复用按接收时间保存的输入；原状态保留原有 TTL 自动回收。
        std::string identity = "event-time-v1:";
        if (sources.empty()) {
            identity += configuration;
        } else {
            identity += "device-sources-v1:" + std::to_string(configuration.size()) + ':' + std::string(configuration);
            for (const auto source : sources) {
                identity += ':' + std::to_string(source.size()) + ':' + std::string(source);
            }
        }
        if (!snapshotDigest.empty()) {
            identity += ":snapshot:" + std::string(snapshotDigest);
        }
        return "iot:derived:state:" + std::string(deviceId) + ':' + utils::sha256Hex(identity);
    }
};

} // namespace service::derived
