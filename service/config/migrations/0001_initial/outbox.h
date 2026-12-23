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
    -- 0: business events, 1: query invalidations, 2: VPN operations.
    lane integer NOT NULL DEFAULT 0 CHECK (lane BETWEEN 0 AND 2),
    claim_id uuid,
    CHECK ((lane = 1) = (event_type = 'query.changed')),
    CHECK (event_type <> 'query.changed' OR schema_version = 2),
    CHECK (event_type <> 'auth.revoked' OR (aggregate_type = 'session' AND schema_version = 1)),
    CHECK (event_type NOT IN ('device.alert.triggered', 'device.alert.resolved') OR
           (aggregate_type = 'alert' AND schema_version = 1 AND
            payload #>> '{data,alert,id}' IS NOT NULL AND payload #>> '{data,alert,id}' <> id::text))
);

CREATE INDEX idx_outbox_event_pending ON public.outbox_event (lane, available_at, occurred_at, id)
    WHERE published_at IS NULL AND dead_lettered_at IS NULL;
CREATE INDEX outbox_oldest ON public.outbox_event (occurred_at)
    WHERE published_at IS NULL AND dead_lettered_at IS NULL;
CREATE INDEX outbox_published ON public.outbox_event (published_at)
    WHERE published_at IS NOT NULL AND dead_lettered_at IS NULL;
CREATE UNIQUE INDEX outbox_dirty_entity ON public.outbox_event (aggregate_type, aggregate_id)
    WHERE lane = 1 AND published_at IS NULL AND dead_lettered_at IS NULL;
CREATE UNIQUE INDEX outbox_debug_deadline ON public.outbox_event (aggregate_type, aggregate_id)
    WHERE event_type = 'debug.expire' AND published_at IS NULL AND dead_lettered_at IS NULL;

CREATE TABLE public.outbox_consumer_receipt (
    consumer_name varchar(150) NOT NULL,
    event_id uuid NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, event_id)
);
CREATE INDEX idx_outbox_consumer_receipt_processed_at ON public.outbox_consumer_receipt (processed_at);

-- A backend writes one stripe per transaction. Individual balances can be negative;
-- their sums give the exact queue totals in the reader's snapshot, even when empty.
CREATE TABLE public.outbox_count (
    stripe integer PRIMARY KEY,
    pending bigint NOT NULL,
    dead bigint NOT NULL
);
INSERT INTO public.outbox_count (stripe, pending, dead) VALUES (0, 0, 0);

CREATE FUNCTION public.route_vpn_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.lane := 2;
    RETURN NEW;
END;
$$;

CREATE TRIGGER route_vpn_event BEFORE INSERT ON public.outbox_event FOR EACH ROW
    WHEN (NEW.aggregate_type = 'vpn' AND NEW.event_type IN ('edge-capability', 'edge-config-result'))
    EXECUTE FUNCTION public.route_vpn_event();

CREATE FUNCTION public.enqueue_query_change(topic text, ids text[], operation text) RETURNS void LANGUAGE sql AS $$
    -- Lock each entity once, in the same order for overlapping batches.
    INSERT INTO public.outbox_event AS dirty (id, event_type, aggregate_type, aggregate_id, action, schema_version, lane)
    SELECT gen_random_uuid(), 'query.changed', topic, entity, operation, 2, 1
    FROM unnest(ids) AS changes(entity)
    GROUP BY entity ORDER BY entity
    ON CONFLICT (aggregate_type, aggregate_id)
        WHERE lane = 1 AND published_at IS NULL AND dead_lettered_at IS NULL
    -- A pending row already covers the change. Preserve its retry deadline unless
    -- a worker could acknowledge a snapshot taken before this commit.
    DO UPDATE SET claim_id = NULL, available_at = EXCLUDED.available_at
        WHERE dirty.claim_id IS NOT NULL;
$$;

CREATE FUNCTION public.track_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    old_pending bigint := 0;
    old_dead bigint := 0;
    new_pending bigint := 0;
    new_dead bigint := 0;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        SELECT count(*) FILTER (WHERE dead_lettered_at IS NULL), count(dead_lettered_at)
        INTO old_pending, old_dead FROM before_events WHERE published_at IS NULL;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        SELECT count(*) FILTER (WHERE dead_lettered_at IS NULL), count(dead_lettered_at)
        INTO new_pending, new_dead FROM after_events WHERE published_at IS NULL;
    END IF;
    IF old_dead > 0 OR new_dead > 0 THEN
        PERFORM public.enqueue_query_change('system', ARRAY[''], TG_OP);
    END IF;
    IF (old_pending, old_dead) <> (new_pending, new_dead) THEN
        INSERT INTO public.outbox_count AS totals (stripe, pending, dead)
        VALUES (pg_backend_pid() % 1024, new_pending - old_pending, new_dead - old_dead)
        ON CONFLICT (stripe) DO UPDATE SET
            pending = totals.pending + EXCLUDED.pending,
            dead = totals.dead + EXCLUDED.dead;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER track_insert AFTER INSERT ON public.outbox_event
    REFERENCING NEW TABLE AS after_events
    FOR EACH STATEMENT EXECUTE FUNCTION public.track_outbox();
CREATE TRIGGER track_update AFTER UPDATE ON public.outbox_event
    REFERENCING OLD TABLE AS before_events NEW TABLE AS after_events
    FOR EACH STATEMENT EXECUTE FUNCTION public.track_outbox();
CREATE TRIGGER track_delete AFTER DELETE ON public.outbox_event
    REFERENCING OLD TABLE AS before_events
    FOR EACH STATEMENT EXECUTE FUNCTION public.track_outbox();

-- NOTIFY coalesces identical wakes until commit. On UPDATE compare OLD/NEW
-- directly, so claims and acknowledgements need no transition-table join.
CREATE FUNCTION public.wake_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM 1 FROM after_events WHERE published_at IS NULL AND dead_lettered_at IS NULL LIMIT 1;
        IF NOT FOUND THEN RETURN NULL; END IF;
    END IF;
    PERFORM pg_notify('iot_outbox_changed', '');
    RETURN NULL;
END;
$$;

CREATE TRIGGER wake_outbox_insert AFTER INSERT ON public.outbox_event
    REFERENCING NEW TABLE AS after_events
    FOR EACH STATEMENT EXECUTE FUNCTION public.wake_outbox();
CREATE TRIGGER wake_outbox_update AFTER UPDATE OF available_at, published_at, dead_lettered_at, lane
    ON public.outbox_event FOR EACH ROW
    WHEN (NEW.published_at IS NULL AND NEW.dead_lettered_at IS NULL AND
          (NEW.available_at < OLD.available_at OR NEW.lane <> OLD.lane OR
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
    DELETE FROM public.outbox_consumer_receipt WHERE (consumer_name, event_id) IN (
        SELECT consumer_name, event_id FROM public.outbox_consumer_receipt
        WHERE processed_at <= cutoff
        ORDER BY processed_at LIMIT 1000 FOR UPDATE SKIP LOCKED
    );
    SELECT least(
        (SELECT min(published_at) FROM public.outbox_event WHERE published_at IS NOT NULL AND dead_lettered_at IS NULL),
        (SELECT min(processed_at) FROM public.outbox_consumer_receipt),
        now()
    ) + lifetime INTO due;
    RETURN greatest(100, ceil(extract(epoch FROM due - clock_timestamp()) * 1000)::bigint);
END;
$$;
)sql";

} // namespace service::config::migrations::initial
