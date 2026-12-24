#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kLocalCommands = R"sql(
DO $local_commands$
BEGIN
    ALTER TABLE public.command_operation
        DROP CONSTRAINT command_operation_queue_kind_check,
        DROP CONSTRAINT command_operation_payload_check;

    -- 已停机进程的连接不能复用。历史行原样保留，旧的未认领命令在启动时
    -- 经正常过期事务拒绝并写事件；已认领的操作仍等原截止时间，不能重发。
    UPDATE public.command_operation
        SET queue_kind = 'local', payload = jsonb_build_object('retired', payload),
            deadline = CASE WHEN claimed_at IS NULL THEN least(now(), deadline) ELSE deadline END
        WHERE queue_kind = 'stream' AND completed_at IS NULL;
    ALTER TABLE public.command_operation
        ADD CONSTRAINT command_operation_queue_kind_check CHECK (
            queue_kind IN ('local', 'list') OR (queue_kind = 'stream' AND completed_at IS NOT NULL)),
        ADD CONSTRAINT command_operation_payload_check CHECK (
            jsonb_typeof(payload) = CASE WHEN queue_kind = 'local' THEN 'object' ELSE 'array' END);

    DROP TRIGGER live ON public.command_operation;
    CREATE TRIGGER live AFTER INSERT OR DELETE OR UPDATE OF status, reason, actual_values, completed_at, deadline
        ON public.command_operation FOR EACH ROW
        WHEN (current_setting('iot.local_reports', true) IS DISTINCT FROM 'on')
        EXECUTE FUNCTION public.publish_query_change('command', 'id');
END;
$local_commands$;
)sql";

} // namespace service::config::migrations
