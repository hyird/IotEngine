#pragma once

#include <string>
#include <string_view>

namespace service::collector::mqtt {

// 同一 Broker 身份的动态主题和报文编号需要与目标租约一起原子检查。
inline std::string sessionKey(std::string_view brokerIdentity) {
    return "iot:mqtt:session:v1:" + std::string(brokerIdentity);
}

inline constexpr std::string_view kLoadSession = R"lua(
if redis.call('GET',KEYS[1])~=ARGV[1] then return redis.error_reply('MQTT target lease lost') end
local binding=redis.call('HGET',KEYS[2],'binding')
if binding and ARGV[2]..binding~=KEYS[1] then
 if redis.call('EXISTS',ARGV[2]..binding)==1 then return redis.error_reply('MQTT client still in use') end
 return {'binding',binding}
end
return redis.call('HGETALL',KEYS[2])
)lua";

// 日志保留期长于 Broker 的七天离线窗口。在线连接复用保活回包续期。
inline constexpr std::string_view kCommitSession = R"lua(
if redis.call('GET',KEYS[1])~=ARGV[1] then return redis.error_reply('MQTT target lease lost') end
local kind=redis.call('TYPE',KEYS[2]).ok
if kind~='none' and kind~='hash' then return redis.error_reply('invalid MQTT journal type') end
if #ARGV<3 or #ARGV%2~=1 then return redis.error_reply('invalid MQTT journal update') end
local binding=redis.call('HGET',KEYS[2],'binding')
if binding and ARGV[3]..binding~=KEYS[1] then
 if ARGV[2]~='1' or #ARGV~=3 or redis.call('EXISTS',ARGV[3]..binding)==1 then
  return redis.error_reply('MQTT client reassigned')
 end
elseif not binding and ARGV[2]~='1' then
 return redis.error_reply('MQTT journal missing')
end
if ARGV[2]=='1' then redis.call('UNLINK',KEYS[2]) end
for i=4,#ARGV,2 do
 if ARGV[i+1]=='' then redis.call('HDEL',KEYS[2],ARGV[i])
 else redis.call('HSET',KEYS[2],ARGV[i],ARGV[i+1]) end
end
redis.call('EXPIRE',KEYS[2],1209600)
return 1
)lua";

} // namespace service::collector::mqtt
