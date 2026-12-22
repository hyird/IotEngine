#pragma once

#include <ruvia/db_migration.h>

namespace service::config::migrations {

// clang-format off
inline ruvia::db_migration schemaCleanup() {
    return ruvia::db_migration({
        .id_ = "0003_schema_cleanup",
        .sql_ = R"sql(DO $migration$
BEGIN
ALTER TABLE public.open_alert_record VALIDATE CONSTRAINT ck_open_alert_record_severity;
ALTER TABLE public.open_alert_record VALIDATE CONSTRAINT ck_open_alert_record_status;
ALTER TABLE public.open_alert_record VALIDATE CONSTRAINT fk_open_alert_record_rule;

DROP TRIGGER IF EXISTS live_edge_node_platform_delete ON public.edge_node_platform;
DROP TRIGGER IF EXISTS live_edge_node_platform_insert ON public.edge_node_platform;
DROP TRIGGER IF EXISTS live_edge_node_platform_update ON public.edge_node_platform;
DROP TABLE IF EXISTS public.edge_node_platform;

ALTER TABLE public.edge_node DROP CONSTRAINT IF EXISTS edge_node_network_config_version_check;
ALTER TABLE public.edge_node DROP COLUMN IF EXISTS network_config_version;
ALTER TABLE public.edge_firmware DROP COLUMN IF EXISTS download_token;

ALTER TABLE public.open_mqtt DROP CONSTRAINT IF EXISTS open_mqtt_status_check;
ALTER TABLE public.open_mqtt ALTER COLUMN status DROP DEFAULT;
ALTER TABLE public.open_mqtt ALTER COLUMN status TYPE public.status_enum USING status::public.status_enum;
ALTER TABLE public.open_mqtt ALTER COLUMN status SET DEFAULT 'enabled'::public.status_enum;

DROP INDEX IF EXISTS public.idx_device_deleted;
DROP INDEX IF EXISTS public.idx_device_group_deleted;
DROP INDEX IF EXISTS public.idx_link_deleted;
DROP INDEX IF EXISTS public.idx_protocol_config_deleted;
DROP INDEX IF EXISTS public.idx_sys_department_deleted;
DROP INDEX IF EXISTS public.idx_sys_role_deleted;
DROP INDEX IF EXISTS public.idx_sys_user_deleted;

CREATE OR REPLACE FUNCTION public.publish_auth_user_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM public.enqueue_query_change('auth', ARRAY[''], TG_OP);
  RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS live_sys_user_update ON public.sys_user;
CREATE TRIGGER live_sys_user_update AFTER UPDATE ON public.sys_user FOR EACH ROW
  WHEN (
    OLD.status IS DISTINCT FROM NEW.status
    OR OLD.department_id IS DISTINCT FROM NEW.department_id
    OR OLD.token_version IS DISTINCT FROM NEW.token_version
    OR OLD.deleted_at IS DISTINCT FROM NEW.deleted_at
  )
  EXECUTE FUNCTION public.publish_auth_user_change();
END;
$migration$;)sql",
    });
}

// clang-format on

} // namespace service::config::migrations
