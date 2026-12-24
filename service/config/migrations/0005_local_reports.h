#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kLocalReports = R"sql(
DO $local_reports$
BEGIN
    -- 投递结果和访问日志不改变访问授权。订阅范围仍由 delivery_targets 通知。
    DROP TRIGGER live ON public.open_access_log;
    DROP TRIGGER live ON public.open_delivery_target;

    -- 归属 Worker 在提交后直接唤醒投递和告警视图，不在刷盘时串行持有 NOTIFY 锁。
    -- 标记只在该批事务内有效；离线复核、管理操作和其他写入仍由数据库通知。
    DROP TRIGGER live ON public.alert_record;
    CREATE TRIGGER live AFTER INSERT OR DELETE OR UPDATE ON public.alert_record FOR EACH ROW
        WHEN (current_setting('iot.local_reports', true) IS DISTINCT FROM 'on')
        EXECUTE FUNCTION public.publish_query_change('alert', 'id');
    DROP TRIGGER wake_outbox_insert ON public.outbox_event;
    CREATE TRIGGER wake_outbox_insert AFTER INSERT ON public.outbox_event FOR EACH ROW
        WHEN (NEW.published_at IS NULL AND NEW.dead_lettered_at IS NULL AND
              current_setting('iot.local_reports', true) IS DISTINCT FROM 'on')
        EXECUTE FUNCTION public.wake_outbox();
END;
$local_reports$;
)sql";

} // namespace service::config::migrations
