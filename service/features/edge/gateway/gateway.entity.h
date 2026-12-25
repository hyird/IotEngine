#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/db_pg_query.h>

namespace service::edge::persistence {

RUVIA_DB_PROJECTION(DebugLink, RUVIA_DB_COLUMN(debug_enabled, bool), RUVIA_DB_COLUMN(node_name, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(
    FirmwareTransferSource,
    RUVIA_DB_COLUMN(storage_path, std::string),
    RUVIA_DB_COLUMN(size_bytes, std::int64_t),
    RUVIA_DB_COLUMN(legacy, bool)
);

RUVIA_DB_PROJECTION(
    FirmwareCleanupSchedule,
    RUVIA_DB_COLUMN(id, std::string),
    RUVIA_DB_COLUMN(storage_path, std::string),
    RUVIA_DB_COLUMN(active_tasks, std::int64_t),
    RUVIA_DB_COLUMN(age_ms, std::int64_t)
);

} // namespace service::edge::persistence

namespace service::edge::gateway {

// 旧版已发任务可能仍为 pending，且没有投递标记。新任务必须已认领。
// 固件传输绑定原会话；切换网络可引起重连，终态回执由当前会话按节点和原任务 ID 结算。
inline ruvia::db_predicate deliveredControl(const auto& status, const ruvia::db_expr& request, std::optional<std::uint64_t> epoch) {
    const auto legacy = ruvia::pg_expr::json_get(request, "delivery").is_null() &&
        ruvia::pg_expr::json_get(request, "sessionEpoch").is_null();
    const auto issued = epoch ? ruvia::pg_expr::json_text_equals(request, "sessionEpoch", std::to_string(*epoch)) : ruvia::pg_expr::json_get_text(request, "sessionEpoch").is_not_null();
    return (legacy && status.in({ "pending", "running", "accepted" })) ||
        (status.in({ "running", "accepted" }) && issued);
}

// 已经发出的唤醒可能晚于换代。旧连接不能从新连接的队列取走任何内容。
inline constexpr std::string_view kTakeQueuedScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end
return redis.call('LPOP',KEYS[2])
)lua";

// 超时清理也会 LREM 同一命令。只丢弃刚刚核实过的队首，不能误删下一条。
inline constexpr std::string_view kDiscardCommandHeadScript = R"lua(
if redis.call('GET',KEYS[1]) ~= ARGV[1] then return -1 end
if redis.call('LINDEX',KEYS[2],0) ~= ARGV[2] then return 0 end
redis.call('LPOP',KEYS[2])
return 1
)lua";

inline constexpr std::string_view kSaveLogResultScript = R"lua(
if redis.call('GET', KEYS[4]) ~= ARGV[4] then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', 60)
if ARGV[2] == '1' then
  redis.call('SET', KEYS[2], ARGV[1])
  redis.call('PUBLISH', KEYS[3], ARGV[3])
end
return redis.call('PUBLISH', KEYS[1], '')
)lua";

inline constexpr std::string_view kSaveNodeResultScript = R"lua(
if redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', 60)
return redis.call('PUBLISH', KEYS[1], '')
)lua";

} // namespace service::edge::gateway
