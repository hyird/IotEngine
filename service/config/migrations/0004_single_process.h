#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kSingleProcess = R"sql(
DO $single_process$
BEGIN
    DROP FUNCTION public.guard_telemetry(uuid[], bigint[]);
    ALTER TABLE public.telemetry_state DROP COLUMN epoch;

    -- 只在订阅范围改变时重读设备集合，投递结果和审计不触发重建。
    CREATE TRIGGER delivery_targets AFTER INSERT OR DELETE OR UPDATE OF access_key_id, status, event_types, deleted_at
        ON public.open_delivery_target FOR EACH ROW EXECUTE FUNCTION public.publish_query_change('delivery-target');
    CREATE TRIGGER delivery_targets AFTER INSERT OR DELETE OR UPDATE ON public.open_access_key_device
        FOR EACH ROW EXECUTE FUNCTION public.publish_query_change('delivery-target');
END;
$single_process$;
)sql";

} // namespace service::config::migrations
