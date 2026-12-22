#pragma once

#include <ruvia/db_migration.h>

namespace service::config::migrations {

// clang-format off
inline ruvia::db_migration accessKeyNotifications() {
    return ruvia::db_migration({
        .id_ = "0006_access_key_notifications",
        .sql_ = R"sql(DO $migration$
BEGIN
-- Audit batches already publish 'access' through open_access_log. Also taking
-- 'auth' for usage alone reverses the lock order of webhook creation and grants.
DROP TRIGGER live_open_access_key_update ON public.open_access_key;
CREATE TRIGGER live_open_access_key_update AFTER UPDATE ON public.open_access_key FOR EACH ROW
  WHEN (ROW(OLD.id,OLD.name,OLD.access_key_prefix,OLD.access_key_hash,OLD.status,OLD.scopes,OLD.expires_at,
            OLD.remark,OLD.created_by,OLD.created_at,OLD.updated_at,OLD.deleted_at)
        IS DISTINCT FROM
        ROW(NEW.id,NEW.name,NEW.access_key_prefix,NEW.access_key_hash,NEW.status,NEW.scopes,NEW.expires_at,
            NEW.remark,NEW.created_by,NEW.created_at,NEW.updated_at,NEW.deleted_at))
  EXECUTE FUNCTION public.publish_auth_user_change();
END;
$migration$;)sql",
    });
}

// clang-format on

} // namespace service::config::migrations
