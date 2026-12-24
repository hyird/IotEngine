#pragma once

#include <string_view>

namespace service::infra::database {

// 仅限允许断电丢失的采集和心跳。true 将设置限制在当前事务，不改变池连接的后续提交。
inline constexpr std::string_view kDeferFlush = "SELECT set_config('synchronous_commit', 'off', true)";

// 采集与同步命令在提交后直接通知本进程。此设置不改变提交的持久性。
inline constexpr std::string_view kLocalReports = "SELECT set_config('iot.local_reports', 'on', true)";

} // namespace service::infra::database
