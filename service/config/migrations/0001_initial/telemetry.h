#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kTelemetry = R"sql(
CREATE TABLE public.device_data_acquisition (
    id uuid NOT NULL,
    report_time timestamptz NOT NULL,
    device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE RESTRICT,
    link_id uuid NOT NULL REFERENCES public.link(id) ON DELETE RESTRICT,
    connection_id uuid NOT NULL,
    protocol text NOT NULL,
    source text NOT NULL,
    occurred_at timestamptz NOT NULL,
    function_code text,
    raw_payload_hex jsonb NOT NULL DEFAULT '[]',
    model_id uuid,
    configuration_digest varchar(64),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, report_time),
    CHECK (protocol IN ('SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT', 'ExternalIO')),
    CHECK (jsonb_typeof(raw_payload_hex) = 'array')
);

CREATE INDEX idx_device_data_acquisition_device_time ON public.device_data_acquisition (device_id, report_time DESC, id DESC);
CREATE INDEX idx_device_data_acquisition_history ON public.device_data_acquisition (device_id, function_code, report_time DESC);
CREATE INDEX idx_device_data_acquisition_link_time ON public.device_data_acquisition (link_id, report_time DESC);

CREATE TABLE public.device_data (
    report_time timestamptz NOT NULL,
    acquisition_id uuid NOT NULL,
    device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE RESTRICT,
    point_id text NOT NULL,
    link_id uuid NOT NULL REFERENCES public.link(id) ON DELETE RESTRICT,
    connection_id uuid NOT NULL,
    protocol text NOT NULL,
    source text NOT NULL,
    occurred_at timestamptz NOT NULL,
    model_id uuid,
    configuration_digest varchar(64),
    function_code text,
    point_name text NOT NULL DEFAULT '',
    unit text NOT NULL DEFAULT '',
    value_type text NOT NULL,
    quality text NOT NULL DEFAULT 'good',
    value_int bigint,
    value_double double precision,
    value_bool boolean,
    value_text text,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (device_id, point_id, report_time, acquisition_id),
    CHECK (protocol IN ('SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT', 'ExternalIO')),
    CHECK (value_type IN ('number', 'boolean', 'string', 'null', 'json', 'media'))
);

CREATE INDEX idx_device_data_acquisition ON public.device_data (acquisition_id, report_time DESC);
CREATE INDEX idx_device_data_device_time ON public.device_data (device_id, report_time DESC, acquisition_id DESC);
CREATE INDEX idx_device_data_link_time ON public.device_data (link_id, report_time DESC);

CREATE TABLE public.device_data_ingest_state (
    device_id uuid PRIMARY KEY REFERENCES public.device(id) ON DELETE CASCADE,
    last_observed_at timestamptz,
    last_observed_id uuid,
    last_data jsonb,
    previous_data jsonb,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((last_observed_at IS NULL) = (last_observed_id IS NULL))
);

CREATE TABLE public.device_data_storage_state (
    device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE CASCADE,
    stream varchar(36) NOT NULL,
    last_stored_at timestamptz NOT NULL,
    PRIMARY KEY (device_id, stream)
);

CREATE TABLE public.device_latest_value (
    device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE CASCADE,
    element_id text NOT NULL,
    value jsonb NOT NULL,
    observed_at timestamptz NOT NULL,
    record_id uuid NOT NULL,
    sequence text NOT NULL DEFAULT '',
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (device_id, element_id)
);

-- TimescaleDB creates the time indexes. Chunk and compression policies are runtime settings.
PERFORM public.create_hypertable('public.device_data_acquisition', 'report_time', chunk_time_interval => INTERVAL '7 days');
ALTER TABLE public.device_data_acquisition SET (
    timescaledb.compress = true,
    timescaledb.compress_segmentby = 'device_id',
    timescaledb.compress_orderby = 'report_time DESC, id DESC'
);

PERFORM public.create_hypertable('public.device_data', 'report_time', chunk_time_interval => INTERVAL '7 days');
ALTER TABLE public.device_data SET (
    timescaledb.compress = true,
    timescaledb.compress_segmentby = 'device_id, point_id',
    timescaledb.compress_orderby = 'report_time DESC, acquisition_id DESC'
);
)sql";

} // namespace service::config::migrations::initial
