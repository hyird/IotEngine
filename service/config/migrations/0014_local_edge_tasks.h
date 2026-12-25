#pragma once

#include <string_view>

namespace service::config::migrations {

// 新连接在 Hello 后直接恢复 edge_task 中仍未发送的封存请求。这里只退休旧唤醒，
// 不改任务正文、代次、执行结果或已经进入死信的历史。
inline constexpr std::string_view kLocalEdgeTasks = R"sql(
UPDATE public.outbox_event SET published_at = clock_timestamp(), claim_id = NULL
WHERE aggregate_type = 'edge_node' AND event_type = 'edge.task'
  AND published_at IS NULL AND dead_lettered_at IS NULL;
)sql";

} // namespace service::config::migrations
