#pragma once

#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

namespace service::infra::database {

// 含 NOTIFY 的事务从提交到落盘独占全库唯一的通知锁，磁盘较慢时其他写入随之排队。
// 高频写入在事务内执行 kDeferFlush 改为异步提交，锁只持有极短时间；提交后用 flushCommitted
// 单独等待 WAL 落盘，期间可与其他事务合并刷盘。落盘前数据库崩溃等同于没有提交，
// 因此对外确认或执行不可撤销的动作之前必须先等它返回。
inline constexpr std::string_view kDeferFlush = "SELECT set_config('synchronous_commit', 'off', true)";

inline ruvia::task<void> flushCommitted(ruvia::db_executor database) {
    (void)co_await database.query("SELECT pg_logical_emit_message(false, 'iot', '', true)");
}

} // namespace service::infra::database
