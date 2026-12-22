#pragma once

#include <ruvia/db_migration.h>

namespace service::config::migrations {

// clang-format off
inline ruvia::db_migration outboxDelivery() {
    return ruvia::db_migration({
        .id_ = "0002_outbox_delivery",
        .sql_ = R"sql(DO $migration$
DECLARE migrated text;
BEGIN
-- 0: durable business events (also accepts legacy notifications), 1: invalidations, 2: VPN.
ALTER TABLE public.outbox_event ADD COLUMN lane integer NOT NULL DEFAULT 0 CHECK (lane BETWEEN 0 AND 2),
    ADD COLUMN claim_id uuid;
CREATE FUNCTION public.route_vpn_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.lane := 2;
  RETURN NEW;
END $$;
CREATE TRIGGER route_vpn_event BEFORE INSERT ON public.outbox_event FOR EACH ROW
  WHEN (NEW.aggregate_type='vpn' AND NEW.event_type IN ('edge-capability','edge-config-result'))
  EXECUTE FUNCTION public.route_vpn_event();
UPDATE public.outbox_event SET lane=2 WHERE published_at IS NULL AND aggregate_type='vpn'
  AND event_type IN ('edge-capability','edge-config-result');

-- The row is a dirty bit until claimed. Invalidate an in-flight claim exactly once:
-- its eventual success or failure must not acknowledge a newer committed change.
CREATE UNIQUE INDEX outbox_dirty_entity ON public.outbox_event(aggregate_type,aggregate_id)
  WHERE lane=1 AND published_at IS NULL AND dead_lettered_at IS NULL;
CREATE FUNCTION public.enqueue_query_change(topic text, ids text[], operation text) RETURNS void LANGUAGE sql AS $$
  INSERT INTO public.outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,lane)
  SELECT gen_random_uuid(),'query.changed',topic,entity,operation,2,1
  FROM unnest(ids) entity ORDER BY entity
  ON CONFLICT (aggregate_type,aggregate_id) WHERE lane=1 AND published_at IS NULL AND dead_lettered_at IS NULL
  DO UPDATE SET claim_id=NULL,available_at=now() WHERE outbox_event.claim_id IS NOT NULL
$$;

-- Collapse pre-upgrade ready invalidations only. Leave delayed retries, dead letters
-- and reliable event identities intact. A single whole-topic wake covers old schema 1.
FOR migrated IN
  WITH stale AS (
    DELETE FROM public.outbox_event WHERE event_type='query.changed' AND published_at IS NULL
      AND dead_lettered_at IS NULL AND attempts=0 AND available_at<=now()
    RETURNING aggregate_type
  ) SELECT DISTINCT aggregate_type FROM stale
LOOP
  PERFORM public.enqueue_query_change(migrated,ARRAY[''],'UPDATE');
END LOOP;

CREATE OR REPLACE FUNCTION public.publish_query_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE ids text[];
BEGIN
  IF TG_NARGS > 1 THEN
    EXECUTE format('SELECT array_agg(entity) FROM (SELECT DISTINCT %I::text AS entity FROM query_changed_rows LIMIT 1001) s', TG_ARGV[1])
      INTO ids;
    IF ids IS NULL THEN RETURN NULL; END IF;
    IF cardinality(ids)>1000 OR array_position(ids,NULL) IS NOT NULL THEN ids:=ARRAY['']; END IF;
  ELSE
    IF NOT EXISTS (SELECT 1 FROM query_changed_rows) THEN RETURN NULL; END IF;
    ids:=ARRAY[''];
  END IF;
  PERFORM public.enqueue_query_change(TG_ARGV[0],ids,TG_OP);
  RETURN NULL;
END $$;
CREATE OR REPLACE FUNCTION public.publish_edge_task_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM public.enqueue_query_change(CASE WHEN task_type='io' THEN TG_ARGV[0] ELSE 'edge' END,
      array_agg(DISTINCT node_id::text),TG_OP)
  FROM query_changed_rows GROUP BY CASE WHEN task_type='io' THEN TG_ARGV[0] ELSE 'edge' END;
  RETURN NULL;
END $$;
CREATE OR REPLACE FUNCTION public.publish_edge_dtu_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP='UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF;
  PERFORM public.enqueue_query_change('edge-dtu',ARRAY[COALESCE(NEW.node_id,OLD.node_id)::text],TG_OP);
  RETURN NULL;
END $$;

DROP TRIGGER live_edge_node_update ON public.edge_node;
CREATE FUNCTION public.publish_edge_update() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE cursors text[] := ARRAY['reportReceivedAtMs','reportEpoch','reportSequence'];
BEGIN
  IF NEW.name IS DISTINCT FROM OLD.name THEN
    PERFORM public.enqueue_query_change('link',ARRAY[''],TG_OP);
  END IF;
  IF NEW.updated_at IS DISTINCT FROM OLD.updated_at OR NEW.capability-cursors IS DISTINCT FROM OLD.capability-cursors
     OR to_jsonb(NEW)-'capability' IS DISTINCT FROM to_jsonb(OLD)-'capability' THEN
    PERFORM public.enqueue_query_change('edge',ARRAY[NEW.id::text],TG_OP);
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER live_edge_node_update AFTER UPDATE ON public.edge_node FOR EACH ROW
  EXECUTE FUNCTION public.publish_edge_update();

DROP TRIGGER live_dead_letters ON public.outbox_event;
DROP FUNCTION public.publish_dead_letter_change();
DROP INDEX public.idx_outbox_event_pending;
CREATE INDEX idx_outbox_event_pending ON public.outbox_event(lane,available_at,occurred_at,id)
  WHERE published_at IS NULL AND dead_lettered_at IS NULL;
CREATE INDEX outbox_oldest ON public.outbox_event(occurred_at)
  WHERE published_at IS NULL AND dead_lettered_at IS NULL;
CREATE INDEX outbox_published ON public.outbox_event(published_at)
  WHERE published_at IS NOT NULL AND dead_lettered_at IS NULL;

-- A backend always writes the same stripe in a transaction. No global counter
-- lock in the producer path, and the sum is exact in the reader's MVCC snapshot.
CREATE TABLE public.outbox_count (stripe integer PRIMARY KEY, pending bigint NOT NULL, dead bigint NOT NULL);
INSERT INTO public.outbox_count SELECT 0,count(*) FILTER (WHERE dead_lettered_at IS NULL),
  count(*) FILTER (WHERE dead_lettered_at IS NOT NULL) FROM public.outbox_event WHERE published_at IS NULL;
CREATE FUNCTION public.track_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p bigint:=0; d bigint:=0; old_p bigint:=0; old_d bigint:=0;
BEGIN
  IF TG_OP<>'INSERT' THEN
    SELECT count(*) FILTER (WHERE dead_lettered_at IS NULL),count(*) FILTER (WHERE dead_lettered_at IS NOT NULL)
    INTO old_p,old_d FROM before_events WHERE published_at IS NULL;
  END IF;
  IF TG_OP<>'DELETE' THEN
    SELECT count(*) FILTER (WHERE dead_lettered_at IS NULL),count(*) FILTER (WHERE dead_lettered_at IS NOT NULL)
    INTO p,d FROM after_events WHERE published_at IS NULL;
  END IF;
  IF d+old_d>0 THEN PERFORM public.enqueue_query_change('system',ARRAY[''],TG_OP); END IF;
  IF (p,d) IS DISTINCT FROM (old_p,old_d) THEN
    INSERT INTO public.outbox_count VALUES(pg_backend_pid()%1024,p-old_p,d-old_d)
    ON CONFLICT (stripe) DO UPDATE SET pending=outbox_count.pending+excluded.pending,dead=outbox_count.dead+excluded.dead;
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER track_insert AFTER INSERT ON public.outbox_event REFERENCING NEW TABLE AS after_events
  FOR EACH STATEMENT EXECUTE FUNCTION public.track_outbox();
CREATE TRIGGER track_update AFTER UPDATE ON public.outbox_event REFERENCING OLD TABLE AS before_events NEW TABLE AS after_events
  FOR EACH STATEMENT EXECUTE FUNCTION public.track_outbox();
CREATE TRIGGER track_delete AFTER DELETE ON public.outbox_event REFERENCING OLD TABLE AS before_events
  FOR EACH STATEMENT EXECUTE FUNCTION public.track_outbox();

CREATE FUNCTION public.prune_outbox(days integer) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE lifetime interval:=make_interval(days=>days); due timestamptz;
BEGIN
  DELETE FROM public.outbox_event WHERE id IN (
    SELECT id FROM public.outbox_event WHERE published_at IS NOT NULL AND dead_lettered_at IS NULL
      AND published_at <= now()-lifetime ORDER BY published_at LIMIT 1000 FOR UPDATE SKIP LOCKED);
  DELETE FROM public.outbox_consumer_receipt WHERE (consumer_name,event_id) IN (
    SELECT consumer_name,event_id FROM public.outbox_consumer_receipt
      WHERE processed_at <= now()-lifetime ORDER BY processed_at LIMIT 1000 FOR UPDATE SKIP LOCKED);
  SELECT least((SELECT min(published_at) FROM public.outbox_event WHERE published_at IS NOT NULL AND dead_lettered_at IS NULL),
               (SELECT min(processed_at) FROM public.outbox_consumer_receipt),now())+lifetime INTO due;
  RETURN greatest(100,ceil(extract(epoch FROM due-clock_timestamp())*1000)::bigint);
END $$;
END;
$migration$;)sql",
    });
}

// clang-format on

} // namespace service::config::migrations
