#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kLocalDelivery = R"sql(
DO $local_delivery$
BEGIN
    -- 父事件保存身份、设备和原始数据。只给失败目标保留已经签过名的正文，绝不复制凭据。
    CREATE TABLE public.open_delivery_progress (
        event_id uuid NOT NULL REFERENCES public.outbox_event(id) ON DELETE CASCADE,
        target_id uuid NOT NULL,
        access_key_id uuid NOT NULL,
        kind varchar(16) NOT NULL CHECK (kind IN ('webhook','mqtt')),
        attempts integer NOT NULL CHECK (attempts > 0),
        retry_at timestamptz,
        expires_at timestamptz,
        body text,
        PRIMARY KEY (event_id, target_id),
        CHECK ((retry_at IS NULL AND expires_at IS NULL AND body IS NULL) OR
               (retry_at IS NOT NULL AND expires_at IS NOT NULL AND body IS NOT NULL AND retry_at <= expires_at))
    );
    CREATE INDEX open_delivery_due ON public.open_delivery_progress (retry_at, event_id, target_id)
        WHERE retry_at IS NOT NULL;
    DROP INDEX public.idx_outbox_event_pending;
    CREATE INDEX outbox_actions ON public.outbox_event (vpn, available_at, occurred_at, id)
        WHERE published_at IS NULL AND dead_lettered_at IS NULL AND aggregate_type NOT IN ('telemetry','command','alert');
    CREATE INDEX outbox_reports ON public.outbox_event (available_at, occurred_at, id)
        WHERE published_at IS NULL AND dead_lettered_at IS NULL AND aggregate_type IN ('telemetry','command','alert');

    -- 旧进程可能停在领取后。升级前已排空旧流，不再等待其租约。
    UPDATE public.outbox_event SET claim_id = NULL, available_at = now()
     WHERE claim_id IS NOT NULL AND aggregate_type IN ('telemetry','command','alert')
       AND published_at IS NULL AND dead_lettered_at IS NULL;

    -- 运维可将 Outbox 保留期设为一天，不能因此截短目标的七天重试窗口。
    CREATE OR REPLACE FUNCTION public.prune_outbox(days integer) RETURNS bigint LANGUAGE plpgsql AS $$
    DECLARE
        lifetime interval := make_interval(days => days);
        due timestamptz;
    BEGIN
        DELETE FROM public.outbox_event WHERE id IN (
            SELECT e.id FROM public.outbox_event e
             WHERE e.published_at <= now() - lifetime AND e.dead_lettered_at IS NULL
               AND NOT EXISTS (SELECT FROM public.open_delivery_progress p WHERE p.event_id = e.id AND p.retry_at IS NOT NULL)
             ORDER BY e.published_at LIMIT 1000 FOR UPDATE SKIP LOCKED
        );
        SELECT least(min(e.published_at), now()) + lifetime INTO due
          FROM public.outbox_event e WHERE e.published_at IS NOT NULL AND e.dead_lettered_at IS NULL
           AND NOT EXISTS (SELECT FROM public.open_delivery_progress p WHERE p.event_id = e.id AND p.retry_at IS NOT NULL);
        RETURN greatest(100, ceil(extract(epoch FROM due - clock_timestamp()) * 1000)::bigint);
    END;
    $$;
END;
$local_delivery$;
)sql";

} // namespace service::config::migrations
