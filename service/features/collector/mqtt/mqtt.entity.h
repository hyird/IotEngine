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
if redis.call('HGET',KEYS[1],'connection')~=ARGV[1] then return redis.error_reply('stale MQTT connection') end
if ARGV[3]=='clear' then return redis.call('UNLINK',KEYS[1]) end
local binding=redis.call('HGET',KEYS[1],'binding')
if binding and binding~=ARGV[2] then return redis.error_reply('MQTT client reassigned') end
if ARGV[3]=='reset' then
 redis.call('UNLINK',KEYS[1])
 redis.call('HSET',KEYS[1],'connection',ARGV[1],'binding',ARGV[2])
elseif not binding then return redis.error_reply('MQTT journal missing') end
for i=4,#ARGV,2 do
 if ARGV[i+1]=='' then redis.call('HDEL',KEYS[1],ARGV[i])
 else redis.call('HSET',KEYS[1],ARGV[i],ARGV[i+1]) end
end
redis.call('EXPIRE',KEYS[1],1209600)
return 1
)lua";

} // namespace service::collector::mqtt
