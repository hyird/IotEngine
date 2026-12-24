#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>

namespace service::command::persistence {

// KEYS: 队列、Stream 输入频道。ARGV: 类型、深度上限、条数、最少接受条数，随后为
// List 二进制值或每条 Stream 的“字段值个数 + 键值对”。已认领命令按余量接受前缀，整批提交则要求全部放得下。
inline constexpr std::string_view kPendingBatchDispatchScript = R"lua(
local stream=ARGV[1]=='stream'
local depth=stream and redis.call('XLEN',KEYS[1]) or redis.call('LLEN',KEYS[1])
local accepted=math.min(tonumber(ARGV[3]),tonumber(ARGV[2])-depth)
if accepted<tonumber(ARGV[4]) then return 0 end
if stream then
  local offset=5
  for task=1,accepted do
    local size=tonumber(ARGV[offset])
    local id=redis.call('XADD',KEYS[1],'*',unpack(ARGV,offset+1,offset+size))
    redis.call('PUBLISH',KEYS[2],id)
    offset=offset+size+1
  end
else
  -- 分段避免大批量超过 Lua unpack 的栈上限。
  for first=5,accepted+4,1024 do
    redis.call('RPUSH',KEYS[1],unpack(ARGV,first,math.min(first+1023,accepted+4)))
  end
end
return accepted
)lua";

RUVIA_DB_ENTITY(CommandRequestEntity, "command_request", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(actor, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }), RUVIA_DB_COLUMN(idempotency_key, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_PROJECTION(ClaimedCommand, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(queue_key, std::string), RUVIA_DB_COLUMN(queue_kind, std::string), RUVIA_DB_COLUMN(payload, std::string), RUVIA_DB_COLUMN(node_id, std::string), RUVIA_DB_COLUMN(max_length, std::int32_t));
RUVIA_DB_PROJECTION(PriorRequest, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(same, bool));
RUVIA_DB_PROJECTION(EdgeRoute, RUVIA_DB_COLUMN(edge_node_id, std::string), RUVIA_DB_COLUMN(remote_control, bool), RUVIA_DB_COLUMN(applied, bool));

} // namespace service::command::persistence
