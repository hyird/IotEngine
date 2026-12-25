#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>

#include "service/features/edge/gateway/gateway.types.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"

namespace service::edge::persistence {

RUVIA_DB_PROJECTION(CapabilityDelta, RUVIA_DB_COLUMN(new_session, bool), RUVIA_DB_COLUMN(changed, bool), RUVIA_DB_COLUMN(configuration_changed, bool), RUVIA_DB_COLUMN(vpn_changed, bool));

// Hello 在节点行写入代次。等待行锁后 PostgreSQL 重新核对谓词，不能只在发 SQL 前读一次 Redis。
inline ruvia::db_predicate helloEpoch(std::uint64_t epoch, std::string_view alias = {}) {
    using Node = edge_node::entities::EdgeNodeEntity;
    return ruvia::pg_expr::json_text_equals(Node::column<"capability">(alias).to_expr(), "helloEpoch", std::to_string(epoch));
}

// 跨表写回执时先锁同一节点；共享锁只阻止接管和节点状态写入，不串行其他节点或遥测。
ruvia::db_predicate ownsNode(const gateway::ConnectionIdentity& identity, ruvia::db_row_lock mode = ruvia::db_row_lock::share);

// 遥测可捎带同一份设备状态。每次保留最新活动时间，只有连接状态变化才唤醒读者。
inline constexpr std::string_view kSaveDeviceStatusScript = R"lua(
if redis.call('GET',KEYS[2]) ~= ARGV[9] then return 0 end
local old=redis.call('HMGET',KEYS[1],'state','reason','client_count','clients','session','sequence')
local sequence=old[6]
if old[5] == ARGV[9] and sequence and (#sequence > #ARGV[10] or (#sequence == #ARGV[10] and sequence >= ARGV[10])) then return 0 end
redis.call('HSET',KEYS[1],'node_id',ARGV[1],'device_id',ARGV[2],'state',ARGV[3],
 'reason',ARGV[4],'client_count',ARGV[5],'clients',ARGV[6],
 'last_activity_at_ms',ARGV[7],'updated_at_ms',ARGV[8],'session',ARGV[9],'sequence',ARGV[10])
if old[5] ~= ARGV[9] then return 1 end
for i=1,4 do
 if old[i] ~= ARGV[i+2] then return 1 end
end
return 0
)lua";

inline constexpr std::string_view kSaveIoStateScript = R"lua(
if redis.call('GET',KEYS[2]) ~= ARGV[1] then return 0 end
local previous=redis.call('GET',KEYS[1])
if previous then
 local old=cjson.decode(previous)
 if old.session == ARGV[1] then
  local sequence=old.sequence
  if sequence and (#sequence > #ARGV[4] or (#sequence == #ARGV[4] and sequence >= ARGV[4])) then return 0 end
  if old.snapshot == ARGV[2] then redis.call('SET',KEYS[1],ARGV[3]); return 0 end
 end
end
redis.call('SET',KEYS[1],ARGV[3])
return 1
)lua";

} // namespace service::edge::persistence
