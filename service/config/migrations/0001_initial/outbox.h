#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kOutbox = R"sql(
CREATE TABLE public.outbox_event (
    id uuid PRIMARY KEY,
    event_type varchar(100) NOT NULL,
    aggregate_type varchar(100) NOT NULL,
    aggregate_id text NOT NULL,
    action varchar(50) NOT NULL,
    schema_version integer NOT NULL,
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    occurred_at timestamptz NOT NULL DEFAULT now(),
    available_at timestamptz NOT NULL DEFAULT now(),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error text,
    published_at timestamptz,
    dead_lettered_at timestamptz,
    -- VPN 操作耗时较长，单独认领，不阻塞其他事件。
    vpn boolean NOT NULL GENERATED ALWAYS AS (aggregate_type = 'vpn') STORED,
    claim_id uuid,
    CHECK (event_type <> 'auth.revoked' OR (aggregate_type = 'session' AND schema_version = 1)),
    CHECK (event_type NOT IN ('device.alert.triggered', 'device.alert.resolved') OR
           (aggregate_type = 'alert' AND schema_version = 1 AND
            payload #>> '{data,alert,id}' IS NOT NULL AND payload #>> '{data,alert,id}' <> id::text))
);

CREATE INDEX idx_outbox_event_pending ON public.outbox_event (vpn, available_at, occurred_at, id)
    WHERE published_at IS NULL AND dead_lettered_at IS NULL;
CREATE INDEX outbox_oldest ON public.outbox_event (occurred_at)
    WHERE published_at IS NULL AND dead_lettered_at IS NULL;
CREATE INDEX outbox_published ON public.outbox_event (published_at)
    WHERE published_at IS NOT NULL AND dead_lettered_at IS NULL;
CREATE INDEX outbox_dead ON public.outbox_event (dead_lettered_at) WHERE dead_lettered_at IS NOT NULL;
CREATE UNIQUE INDEX outbox_debug_deadline ON public.outbox_event (aggregate_type, aggregate_id)
    WHERE event_type = 'debug.expire' AND published_at IS NULL AND dead_lettered_at IS NULL;

-- 数据库是唤醒协调者的唯一途径，随事务提交送达：'outbox' 有待投递事件，'alert' 有离线截止时间，
-- 'live <主题> <ID,…>' 通知页面和缓存重查，ID 为空表示整个主题。
CREATE FUNCTION public.notify_query_change(topic text, ids text[]) RETURNS void LANGUAGE sql AS $$
    -- 单条通知上限 8000 字节，超出即刷新整个主题。
    SELECT pg_notify('iot_changed', 'live ' || topic || ' ' || CASE WHEN octet_length(joined) < 7900 THEN joined ELSE '' END)
    FROM (SELECT coalesce(string_agg(DISTINCT id, ','), '') AS joined FROM unnest(ids) AS changes(id)) AS batch;
$$;

CREATE FUNCTION public.wake_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('iot_changed', 'outbox');
    RETURN NULL;
END;
$$;

CREATE TRIGGER wake_outbox_insert AFTER INSERT ON public.outbox_event FOR EACH ROW
    WHEN (NEW.published_at IS NULL AND NEW.dead_lettered_at IS NULL)
    EXECUTE FUNCTION public.wake_outbox();
-- 认领和确认不唤醒，只有提前或恢复的待投递事件才需要。
CREATE TRIGGER wake_outbox_update AFTER UPDATE OF available_at, published_at, dead_lettered_at
    ON public.outbox_event FOR EACH ROW
    WHEN (NEW.published_at IS NULL AND NEW.dead_lettered_at IS NULL AND
          (NEW.available_at < OLD.available_at OR
           OLD.published_at IS NOT NULL OR OLD.dead_lettered_at IS NOT NULL))
    EXECUTE FUNCTION public.wake_outbox();

CREATE FUNCTION public.prune_outbox(days integer) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    lifetime interval := make_interval(days => days);
    cutoff timestamptz := now() - lifetime;
    due timestamptz;
BEGIN
    DELETE FROM public.outbox_event WHERE id IN (
        SELECT id FROM public.outbox_event
        WHERE published_at <= cutoff AND dead_lettered_at IS NULL
        ORDER BY published_at LIMIT 1000 FOR UPDATE SKIP LOCKED
    );
    SELECT least(min(published_at), now()) + lifetime INTO due
    FROM public.outbox_event WHERE published_at IS NOT NULL AND dead_lettered_at IS NULL;
    RETURN greatest(100, ceil(extract(epoch FROM due - clock_timestamp()) * 1000)::bigint);
END;
$$;
)sql";

} // namespace service::config::migrations::initial
