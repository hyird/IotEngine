#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kEdgeTaskDelivery = R"sql(
DO $edge_delivery$
BEGIN
    CREATE INDEX edge_pending_delivery ON public.edge_task (node_id, created_at, id)
        WHERE status = 'pending' AND task_type IN ('network', 'firmware')
          AND request ->> 'delivery' IS NOT NULL;
    -- 历史记录可能没有有效截止；仅把它们标为结果未确认，不解锁通道。
    CREATE INDEX edge_io_result_deadline ON public.edge_task
        ((CASE WHEN request ->> 'startBeforeMs' ~ '^[0-9]{1,18}$'
               THEN (request ->> 'startBeforeMs')::bigint ELSE 0 END))
        WHERE task_type = 'io' AND status = 'running' AND result = '{}'::jsonb;
END;
$edge_delivery$;
)sql";

} // namespace service::config::migrations
