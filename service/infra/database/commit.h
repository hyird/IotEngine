#pragma once

#include <string_view>

namespace service::infra::database {

// 仅限允许断电丢失的采集和心跳。true 将设置限制在当前事务，不改变池连接的后续提交。
inline constexpr std::string_view kDeferFlush = "SELECT set_config('synchronous_commit', 'off', true)";

} // namespace service::infra::database
