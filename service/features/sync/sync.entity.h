#pragma once

#include <string_view>

namespace service::sync::persistence {

// The ready value is also the publication generation observed before reading SQL.
inline constexpr std::string_view kRefreshScript = R"lua(
if (redis.call('GET', KEYS[2]) or '') ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1])
for index = 3, #ARGV do redis.call('SADD', KEYS[1], ARGV[index]) end
redis.call('SET', KEYS[2], ARGV[2])
return 1
)lua";

} // namespace service::sync::persistence
