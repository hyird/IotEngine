#pragma once

#include <string_view>

namespace service::config::migrations::database_paths {

inline constexpr std::string_view kStorage = R"sql(
-- Both history APIs read complete acquisitions. Keep their common values
-- adjacent within a device; existing compressed chunks need no rewrite.
ALTER TABLE public.device_data SET (
    timescaledb.compress_segmentby = 'device_id',
    timescaledb.compress_orderby = 'report_time DESC, acquisition_id DESC, point_id'
);

-- Only replayed derived data is replaced, never the original input stream.
CREATE INDEX device_data_derived_replay ON public.device_data
    (device_id, connection_id, configuration_digest, report_time)
    WHERE source = 'derived' AND configuration_digest IS NOT NULL;
CREATE INDEX device_acquisition_derived_replay ON public.device_data_acquisition
    (device_id, connection_id, configuration_digest, report_time)
    WHERE source = 'derived' AND configuration_digest IS NOT NULL;
CREATE INDEX edge_firmware_tasks ON public.edge_task ((request ->> 'firmware_id'))
    WHERE task_type = 'firmware';

-- Replay always reads the payload. Prefer compressed inline values when
-- they fit; PostgreSQL still moves oversized samples out of line.
ALTER TABLE public.edge_acquisition_sample ALTER COLUMN payload SET STORAGE MAIN;
IF EXISTS (SELECT FROM pg_settings WHERE name = 'default_toast_compression' AND 'lz4' = ANY(enumvals)) THEN
    ALTER TABLE public.edge_acquisition_sample ALTER COLUMN payload SET COMPRESSION lz4;
END IF;

CREATE FUNCTION public.prune_alert_receipts() RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    lifetime constant interval := interval '7 days';
    due timestamptz;
BEGIN
    DELETE FROM public.alert_evaluation_receipt WHERE message_id IN (
        SELECT message_id FROM public.alert_evaluation_receipt
        WHERE created_at < now() - lifetime
        ORDER BY created_at LIMIT 1000 FOR UPDATE SKIP LOCKED
    );
    -- No new receipt can expire sooner than a full retention window from
    -- an empty queue. Due rows skipped because of a lock remain eligible.
    SELECT least(min(created_at), now()) + lifetime INTO due FROM public.alert_evaluation_receipt;
    RETURN greatest(100, ceil(extract(epoch FROM due - clock_timestamp()) * 1000)::bigint);
END;
$$;
)sql";

} // namespace service::config::migrations::database_paths
