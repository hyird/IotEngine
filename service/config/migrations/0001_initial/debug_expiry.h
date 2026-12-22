#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kDebugExpiry = R"sql(
-- Retire the old event before scheduling another deadline. A delayed completion
-- from a previous claim cannot acknowledge the new lease.
CREATE FUNCTION public.schedule_debug_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' AND OLD.debug_enabled THEN
        UPDATE public.outbox_event SET published_at = clock_timestamp(), claim_id = NULL
        WHERE event_type = 'debug.expire' AND aggregate_type = TG_TABLE_NAME AND aggregate_id = OLD.id::text
            AND published_at IS NULL AND dead_lettered_at IS NULL;
    END IF;
    IF TG_OP <> 'DELETE' AND NEW.debug_enabled AND NEW.deleted_at IS NULL THEN
        INSERT INTO public.outbox_event (id, event_type, aggregate_type, aggregate_id, action, schema_version, available_at)
        VALUES (gen_random_uuid(), 'debug.expire', TG_TABLE_NAME, NEW.id::text, 'expire', 1, clock_timestamp() + interval '5 minutes');
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER schedule_debug_expiry AFTER INSERT OR DELETE OR UPDATE OF debug_enabled, deleted_at ON public.device
    FOR EACH ROW EXECUTE FUNCTION public.schedule_debug_expiry();
CREATE TRIGGER schedule_debug_expiry AFTER INSERT OR DELETE OR UPDATE OF debug_enabled, deleted_at ON public.link
    FOR EACH ROW EXECUTE FUNCTION public.schedule_debug_expiry();
)sql";

} // namespace service::config::migrations::initial
