#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kLocalChanges = R"sql(
DO $local_changes$
DECLARE
    hook record;
BEGIN
    -- 仅卸载服务自己的通知触发器，不动生成待办、维护约束和业务截止的触发器。
    FOR hook IN
        SELECT tgrelid::regclass AS relation, tgname FROM pg_trigger
        WHERE tgfoid IN ('public.publish_query_change()'::regprocedure, 'public.wake_outbox()'::regprocedure)
          AND NOT tgisinternal
    LOOP
        EXECUTE format('DROP TRIGGER %I ON %s', hook.tgname, hook.relation);
    END LOOP;
    DROP FUNCTION public.publish_query_change();
    DROP FUNCTION public.wake_outbox();

    CREATE OR REPLACE FUNCTION public.stage_vpn_release() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
        NEW.release_id := gen_random_uuid();
        RETURN NEW;
    END;
    $$;
    DROP FUNCTION public.notify_query_change(text, text[]);

    -- 旧队列仅保存复核时刻。由规则和最后一次已提交的活动重建，不影响告警记录。
    DROP TRIGGER arm_alert_deadline ON public.alert_rule;
    DROP TRIGGER arm_alert_deadline ON public.device;
    DROP FUNCTION public.arm_alert_deadline();
    DROP TABLE public.alert_deadline;

    -- 没有可回收的记录时不再唤醒。下一次发布或重试结算会重新安排清理。
    CREATE OR REPLACE FUNCTION public.prune_outbox(days integer) RETURNS bigint LANGUAGE plpgsql AS $$
    DECLARE
        lifetime interval := make_interval(days => days);
        due timestamptz;
    BEGIN
        DELETE FROM public.outbox_event WHERE id IN (
            SELECT e.id FROM public.outbox_event e
             WHERE e.published_at <= now() - lifetime AND e.dead_lettered_at IS NULL
               AND NOT EXISTS (SELECT FROM public.open_delivery_progress p WHERE p.event_id = e.id AND p.retry_at IS NOT NULL)
             ORDER BY published_at LIMIT 1000 FOR UPDATE SKIP LOCKED
        );
        SELECT min(e.published_at) + lifetime INTO due
          FROM public.outbox_event e WHERE e.published_at IS NOT NULL AND e.dead_lettered_at IS NULL
           AND NOT EXISTS (SELECT FROM public.open_delivery_progress p WHERE p.event_id = e.id AND p.retry_at IS NOT NULL);
        IF due IS NOT NULL THEN
            RETURN greatest(100, ceil(extract(epoch FROM due - clock_timestamp()) * 1000)::bigint);
        END IF;
        RETURN NULL;
    END;
    $$;
END;
$local_changes$;
)sql";

} // namespace service::config::migrations
