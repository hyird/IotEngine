#pragma once

#include <string>
#include <string_view>

namespace service::collector::mqtt {

// 同一 Broker + Client ID 重连后继续使用原有的订阅和在途报文。
inline std::string sessionKey(std::string_view brokerIdentity) {
    return "iot:mqtt:session:v1:" + std::string(brokerIdentity);
}

// 读取和记录连接必须原子执行；换绑只能看到旧绑定，不能恢复它的离线队列。
// 已有日志只在提交时续期，未完成握手的空日志也必须过期。
inline constexpr std::string_view kLoadSession = R"lua(
local binding=redis.call('HGET',KEYS[1],'binding')
redis.call('HSET',KEYS[1],'connection',ARGV[1])
if not binding then redis.call('EXPIRE',KEYS[1],1209600)
elseif binding~=ARGV[2] then return {'binding',binding} end
return redis.call('HGETALL',KEYS[1])
)lua";

// 日志保留期长于 Broker 的七天离线窗口。在线连接复用保活回包续期。
inline constexpr std::string_view kCommitSession = R"lua(
local function commit(key, i, writes, last)
 local connection,binding,mode=ARGV[i],ARGV[i+1],ARGV[i+2]
 local old=redis.call('HMGET',key,'connection','binding')
 if old[1]~=connection then return redis.error_reply('stale MQTT connection') end
 if mode=='clear' then return redis.call('UNLINK',key) end
 if old[2] and old[2]~=binding then return redis.error_reply('MQTT client reassigned') end
 if mode=='reset' then
  redis.call('UNLINK',key)
  redis.call('HSET',key,'connection',connection,'binding',binding)
 elseif not old[2] then return redis.error_reply('MQTT journal missing') end
 -- Bound unpack's stack even for a full subscription refresh.
 for p=i+5,writes,512 do redis.call('HSET',key,unpack(ARGV,p,math.min(p+511,writes))) end
 for p=writes+1,last,512 do redis.call('HDEL',key,unpack(ARGV,p,math.min(p+511,last))) end
 redis.call('EXPIRE',key,1209600)
 return 1
end
local results,i={},1
for n,key in ipairs(KEYS) do
 local writes=i+4+tonumber(ARGV[i+3])
 local last=writes+tonumber(ARGV[i+4])
 local ok,result=pcall(commit,key,i,writes,last)
 results[n]=ok and result or redis.error_reply(result)
 i=last+1
end
return results
)lua";

} // namespace service::collector::mqtt
