#pragma once

#include <ruvia/db_migration.h>

namespace service::config::migrations {

// clang-format off
inline ruvia::db_migration durableActions() {
    return ruvia::db_migration({
        .id_ = "0004_durable_actions",
        .sql_ = R"sql(DO $migration$
BEGIN
ALTER TABLE public.sys_role ALTER COLUMN name TYPE varchar(128), ALTER COLUMN code TYPE varchar(64), ALTER COLUMN description TYPE varchar(500);

-- PostgreSQL delivers NOTIFY only on commit. The coordinator LISTENs before
-- recovering the queue, so a writer need not survive a second network call.
CREATE FUNCTION public.wake_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP='INSERT' THEN
    IF EXISTS (SELECT FROM new_events WHERE published_at IS NULL AND dead_lettered_at IS NULL) THEN
      PERFORM pg_notify('iot_outbox_changed','');
    END IF;
  ELSIF EXISTS (SELECT FROM new_events n JOIN old_events o USING(id)
                WHERE n.published_at IS NULL AND n.dead_lettered_at IS NULL AND n.claim_id IS NULL
                  AND (n.available_at < o.available_at OR o.dead_lettered_at IS NOT NULL OR o.published_at IS NOT NULL)) THEN
    PERFORM pg_notify('iot_outbox_changed','');
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER wake_outbox_insert AFTER INSERT ON public.outbox_event REFERENCING NEW TABLE AS new_events
  FOR EACH STATEMENT EXECUTE FUNCTION public.wake_outbox();
CREATE TRIGGER wake_outbox_update AFTER UPDATE ON public.outbox_event REFERENCING OLD TABLE AS old_events NEW TABLE AS new_events
  FOR EACH STATEMENT EXECUTE FUNCTION public.wake_outbox();

-- Refresh the signed-in profile as well as the authorization facts.
DROP TRIGGER live_sys_user_update ON public.sys_user;
CREATE TRIGGER live_sys_user_update AFTER UPDATE ON public.sys_user FOR EACH ROW
  WHEN (ROW(OLD.status,OLD.department_id,OLD.token_version,OLD.deleted_at,OLD.nickname,OLD.username,OLD.email,OLD.phone)
        IS DISTINCT FROM ROW(NEW.status,NEW.department_id,NEW.token_version,NEW.deleted_at,NEW.nickname,NEW.username,NEW.email,NEW.phone))
  EXECUTE FUNCTION public.publish_auth_user_change();

CREATE OR REPLACE FUNCTION public.advance_acquisition_epoch_device() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF ROW(OLD.name,OLD.link_id,OLD.protocol_config_id,OLD.protocol_params,OLD.protocol_address,OLD.status,OLD.debug_enabled,OLD.deleted_at)
     IS DISTINCT FROM ROW(NEW.name,NEW.link_id,NEW.protocol_config_id,NEW.protocol_params,NEW.protocol_address,NEW.status,NEW.debug_enabled,NEW.deleted_at) THEN
    INSERT INTO public.edge_acquisition_epoch(node_id)
      SELECT DISTINCT edge_node_id FROM public.link WHERE id IN (OLD.link_id,NEW.link_id) AND edge_node_id IS NOT NULL
      ON CONFLICT(node_id) DO UPDATE SET epoch=edge_acquisition_epoch.epoch+1;
  END IF;
  RETURN NULL;
END $$;
DROP TRIGGER lock_acquisition_configuration ON public.device;
DROP TRIGGER advance_acquisition_epoch_device ON public.device;
CREATE TRIGGER lock_acquisition_configuration BEFORE INSERT OR DELETE OR UPDATE OF name,link_id,protocol_config_id,protocol_params,protocol_address,status,debug_enabled,deleted_at ON public.device
  FOR EACH STATEMENT EXECUTE FUNCTION public.lock_acquisition_configuration();
CREATE TRIGGER advance_acquisition_epoch_device AFTER INSERT OR DELETE OR UPDATE OF name,link_id,protocol_config_id,protocol_params,protocol_address,status,debug_enabled,deleted_at ON public.device
  FOR EACH ROW EXECUTE FUNCTION public.advance_acquisition_epoch_device();

-- A new enable supersedes any claim held by an old Worker. Retain the old
-- receipt rather than allowing its delayed completion to close the new lease.
CREATE UNIQUE INDEX outbox_debug_deadline ON public.outbox_event(aggregate_type,aggregate_id)
  WHERE event_type='debug.expire' AND published_at IS NULL AND dead_lettered_at IS NULL;
CREATE FUNCTION public.schedule_debug_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP<>'INSERT' AND OLD.debug_enabled THEN
    UPDATE public.outbox_event SET published_at=clock_timestamp(),claim_id=NULL
      WHERE event_type='debug.expire' AND aggregate_type=TG_TABLE_NAME AND aggregate_id=OLD.id::text
        AND published_at IS NULL AND dead_lettered_at IS NULL;
  END IF;
  IF TG_OP<>'DELETE' AND NEW.debug_enabled AND NEW.deleted_at IS NULL THEN
    INSERT INTO public.outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,available_at)
      VALUES(gen_random_uuid(),'debug.expire',TG_TABLE_NAME,NEW.id::text,'expire',1,clock_timestamp()+interval '5 minutes');
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER schedule_debug_expiry AFTER INSERT OR DELETE OR UPDATE OF debug_enabled,deleted_at ON public.device
  FOR EACH ROW EXECUTE FUNCTION public.schedule_debug_expiry();
CREATE TRIGGER schedule_debug_expiry AFTER INSERT OR DELETE OR UPDATE OF debug_enabled,deleted_at ON public.link
  FOR EACH ROW EXECUTE FUNCTION public.schedule_debug_expiry();
INSERT INTO public.outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
  SELECT gen_random_uuid(),'debug.expire','link',id::text,'expire',1 FROM public.link WHERE debug_enabled AND deleted_at IS NULL
  UNION ALL SELECT gen_random_uuid(),'debug.expire','device',id::text,'expire',1 FROM public.device WHERE debug_enabled AND deleted_at IS NULL;
END;
$migration$;)sql",
    });
}

// clang-format on

} // namespace service::config::migrations
