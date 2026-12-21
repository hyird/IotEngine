#pragma once

#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::edge::persistence {

RUVIA_DB_PROJECTION(EdgeAuthorization, RUVIA_DB_COLUMN(imei, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(enrollment_status, std::string));

RUVIA_DB_PROJECTION(CapabilityDelta, RUVIA_DB_COLUMN(replay, bool), RUVIA_DB_COLUMN(changed, bool), RUVIA_DB_COLUMN(vpn_changed, bool));

inline constexpr std::string_view kSaveIoStateScript = R"lua(
if redis.call('GET',KEYS[2]) ~= ARGV[2] then return 0 end
local previous=redis.call('GET',KEYS[1])
if previous then
 local old=cjson.decode(previous)
 if old.session == ARGV[2] then
  local sequence=old.sequence
  if sequence and (#sequence > #ARGV[6] or (#sequence == #ARGV[6] and sequence >= ARGV[6])) then return 0 end
  if old.snapshot == ARGV[4] then redis.call('SET',KEYS[1],ARGV[5]); return 0 end
 end
end
redis.call('SET',KEYS[1],ARGV[5])
redis.call('PUBLISH',KEYS[3],ARGV[1])
return 1
)lua";

} // namespace service::edge::persistence
