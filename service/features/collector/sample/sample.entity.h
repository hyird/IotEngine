#pragma once

#include <string_view>

namespace service::collector {

// The dispatcher deletes acknowledged records. MAXLEN here would also evict
// unread records from other producers, including acknowledged MQTT samples.
inline constexpr std::string_view kAppendSample = R"lua(
if #KEYS==3 and redis.call('GET',KEYS[3]) then return 0 end
local id=redis.call('XADD',KEYS[1],'*',unpack(ARGV))
if #KEYS==3 then redis.call('SET',KEYS[3],'1','EX',604800) end
redis.call('PUBLISH',KEYS[2],id)
return 1
)lua";

} // namespace service::collector
