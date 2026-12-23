#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kTelemetry = R"sql(
CREATE TABLE public.telemetry_frame (
    device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE RESTRICT,
    report_time timestamptz NOT NULL,
    id uuid NOT NULL,
    link_id uuid NOT NULL REFERENCES public.link(id) ON DELETE RESTRICT,
    connection_id uuid NOT NULL,
    protocol text NOT NULL,
    source text NOT NULL,
    occurred_at timestamptz NOT NULL,
    function_code text,
    raw_payload_hex jsonb NOT NULL DEFAULT '[]',
    model_id uuid,
    configuration_digest text CHECK (length(configuration_digest) <= 64),
    created_at timestamptz NOT NULL DEFAULT now(),
    points jsonb NOT NULL DEFAULT '{}',
    PRIMARY KEY (device_id, report_time, id),
    CHECK (protocol IN ('SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT', 'ExternalIO')),
    CHECK (jsonb_typeof(raw_payload_hex) = 'array'),
    CHECK (jsonb_typeof(points) = 'object')
);
PERFORM public.create_hypertable('public.telemetry_frame', 'report_time',
    chunk_time_interval => INTERVAL '7 days', create_default_indexes => false);
CREATE INDEX telemetry_frame_link ON public.telemetry_frame (link_id, report_time DESC);
CREATE INDEX telemetry_frame_replay ON public.telemetry_frame (device_id, connection_id, configuration_digest, report_time)
    WHERE source = 'derived' AND configuration_digest IS NOT NULL;
ALTER TABLE public.telemetry_frame SET (
    timescaledb.compress = true,
    timescaledb.compress_segmentby = 'device_id',
    timescaledb.compress_orderby = 'report_time DESC, id DESC'
);

-- Separate cursors allow a failed branch to replay without rolling back another.
CREATE TABLE public.telemetry_state (
    device_id uuid PRIMARY KEY REFERENCES public.device(id) ON DELETE CASCADE,
    points jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(points) = 'object'),
    anchors jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(anchors) = 'object'),
    last_sequence text NOT NULL DEFAULT '',
    last_report_at_ms bigint NOT NULL DEFAULT 0,
    online_until_ms bigint NOT NULL DEFAULT 0,
    derived jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(derived) = 'object'),
    -- Last unacknowledged claim can replay a window without advancing it twice.
    derived_base jsonb NOT NULL DEFAULT '{}',
    derived_due_ms bigint,
    alert_sequence text NOT NULL DEFAULT '',
    alert_observed_at_ms bigint NOT NULL DEFAULT 0,
    alert_message_id uuid,
    alert_data jsonb NOT NULL DEFAULT '{}',
    alert_previous_data jsonb NOT NULL DEFAULT '{}',
    alert_activity_at_ms bigint NOT NULL DEFAULT 0
) WITH (fillfactor = 75);
CREATE INDEX telemetry_state_due ON public.telemetry_state (derived_due_ms, device_id) WHERE derived_due_ms IS NOT NULL;
IF EXISTS (SELECT FROM pg_settings WHERE name = 'default_toast_compression' AND 'lz4' = ANY(enumvals)) THEN
    ALTER TABLE public.telemetry_frame ALTER COLUMN points SET COMPRESSION lz4;
    ALTER TABLE public.telemetry_state ALTER COLUMN points SET COMPRESSION lz4;
    ALTER TABLE public.telemetry_state ALTER COLUMN derived SET COMPRESSION lz4;
END IF;
)sql";

} // namespace service::config::migrations::initial
