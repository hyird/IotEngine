#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kDevices = R"sql(
CREATE TABLE public.protocol_config (
    id uuid PRIMARY KEY,
    protocol varchar(20) NOT NULL,
    name varchar(64) NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    config jsonb NOT NULL,
    remark text,
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (protocol IN ('SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT', 'ExternalIO')),
    CHECK (jsonb_typeof(config) = 'object'),
    CHECK (NOT config ?| ARRAY['deviceParameters', 'pollInterval', 'storageInterval']),
    CHECK (jsonb_typeof(config -> 'parameters') = 'array'),
    CONSTRAINT ck_protocol_config_native_points CHECK (
        NOT jsonb_path_exists(config, '$.registers[*] ? (exists (@.scale) || exists (@.offset))')
        AND NOT jsonb_path_exists(config, '$.areas[*] ? (exists (@.scale) || exists (@.offset))')
        AND NOT jsonb_path_exists(config, '$.points[*] ? (exists (@.scale) || exists (@.offset))')
    ),
    CONSTRAINT ck_protocol_config_storage_policy CHECK (
        (config ->> 'storagePolicy' IN ('report', 'change')) IS TRUE
        AND CASE jsonb_typeof(config -> 'storageIntervalSeconds')
            WHEN 'number' THEN (config -> 'storageIntervalSeconds')::numeric BETWEEN 0 AND 86400
                AND scale((config -> 'storageIntervalSeconds')::numeric) = 0
            ELSE NOT config ? 'storageIntervalSeconds'
        END
    )
);

CREATE UNIQUE INDEX idx_protocol_config_name ON public.protocol_config (name) WHERE deleted_at IS NULL;
CREATE INDEX idx_protocol_config_protocol ON public.protocol_config (protocol);

CREATE TABLE public.link (
    id uuid PRIMARY KEY,
    name varchar(100) NOT NULL,
    protocol varchar(20) NOT NULL,
    endpoint jsonb NOT NULL,
    execution varchar(16) NOT NULL,
    edge_node_id uuid REFERENCES public.edge_node(id) ON DELETE RESTRICT,
    status public.status_enum NOT NULL DEFAULT 'enabled',
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    debug_enabled boolean NOT NULL DEFAULT false,
    UNIQUE (id, edge_node_id),
    CHECK (protocol IN ('SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT', 'ExternalIO')),
    CHECK (execution IN ('collector', 'edge')),
    CHECK ((execution = 'edge') = (edge_node_id IS NOT NULL)),
    CHECK (protocol <> 'MQTT' OR (execution = 'collector' AND endpoint ->> 'mode' = 'TCP Client')),
    -- Missing keys yield NULL, which a bare CHECK would accept.
    CONSTRAINT ck_link_endpoint CHECK (CASE
        WHEN protocol = 'ExternalIO' THEN execution = 'edge' AND endpoint = '{"transport":"io"}'::jsonb
        WHEN execution = 'collector' THEN endpoint ->> 'transport' = 'tcp'
            AND CASE endpoint ->> 'mode'
                WHEN 'TCP Server' THEN endpoint ->> 'ip' = '0.0.0.0'
                    AND endpoint ->> 'port' ~ '^[0-9]+$' AND (endpoint ->> 'port')::integer BETWEEN 1 AND 65535
                    AND coalesce(endpoint -> 'targets', '[]'::jsonb) = '[]'::jsonb
                WHEN 'TCP Client' THEN coalesce(endpoint ->> 'ip', '') = ''
                    AND coalesce((endpoint ->> 'port')::integer, 0) = 0
                    AND jsonb_array_length(endpoint -> 'targets') > 0
            END
        ELSE coalesce(endpoint ->> 'interface', '') <> '' AND (
            endpoint ->> 'transport' = 'serial'
            OR (endpoint ->> 'transport' = 'tcp' AND endpoint ->> 'mode' IN ('TCP Server', 'TCP Client')
                AND coalesce(endpoint ->> 'ip', '') <> '' AND endpoint ->> 'port' ~ '^[0-9]+$'
                AND (endpoint ->> 'port')::integer BETWEEN 1 AND 65535)
        )
    END IS TRUE)
);

CREATE UNIQUE INDEX channel_edge_serial_unique ON public.link (edge_node_id, (endpoint ->> 'interface'))
    WHERE deleted_at IS NULL AND execution = 'edge' AND endpoint ->> 'transport' = 'serial';
CREATE UNIQUE INDEX channel_edge_tcp_unique ON public.link (edge_node_id, (endpoint ->> 'interface'), (endpoint ->> 'mode'), (endpoint ->> 'ip'), ((endpoint ->> 'port')::integer))
    WHERE deleted_at IS NULL AND execution = 'edge' AND endpoint ->> 'transport' = 'tcp';
CREATE INDEX idx_link_edge_node ON public.link (edge_node_id) WHERE edge_node_id IS NOT NULL;
CREATE INDEX idx_link_endpoint_mode ON public.link ((endpoint ->> 'mode')) WHERE deleted_at IS NULL;
CREATE INDEX idx_link_execution ON public.link (execution) WHERE deleted_at IS NULL;
CREATE UNIQUE INDEX idx_link_name ON public.link (name) WHERE deleted_at IS NULL;
CREATE INDEX idx_link_protocol ON public.link (protocol);
CREATE INDEX idx_link_status_active ON public.link (status) WHERE deleted_at IS NULL;

CREATE TABLE public.device_group (
    id uuid PRIMARY KEY,
    name varchar(100) NOT NULL,
    parent_id uuid REFERENCES public.device_group(id) ON DELETE RESTRICT,
    status public.status_enum NOT NULL DEFAULT 'enabled',
    sort_order integer NOT NULL DEFAULT 0,
    remark text,
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (sort_order >= 0),
    CHECK (parent_id <> id)
);

CREATE UNIQUE INDEX idx_device_group_name ON public.device_group (name) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_group_parent ON public.device_group (parent_id);

CREATE TABLE public.device (
    id uuid PRIMARY KEY,
    name varchar(100) NOT NULL,
    link_id uuid NOT NULL REFERENCES public.link(id) ON DELETE RESTRICT,
    protocol_config_id uuid NOT NULL REFERENCES public.protocol_config(id) ON DELETE RESTRICT,
    group_id uuid REFERENCES public.device_group(id) ON DELETE RESTRICT,
    status public.status_enum NOT NULL DEFAULT 'enabled',
    protocol_params jsonb NOT NULL DEFAULT '{}',
    remark text,
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    protocol_address text NOT NULL,
    debug_enabled boolean NOT NULL DEFAULT false,
    UNIQUE (id, link_id),
    CHECK (jsonb_typeof(protocol_params) = 'object'),
    CHECK (jsonb_typeof(protocol_params -> 'parameters') = 'object')
);

CREATE UNIQUE INDEX device_channel_address_unique ON public.device (link_id, protocol_address) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_created_by_active ON public.device (created_by, id) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_group ON public.device (group_id) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_link ON public.device (link_id);
CREATE UNIQUE INDEX idx_device_link_code_active ON public.device (link_id, (protocol_params ->> 'device_code'))
    WHERE deleted_at IS NULL AND coalesce(protocol_params ->> 'device_code', '') <> '';
CREATE UNIQUE INDEX idx_device_name ON public.device (name) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_protocol ON public.device (protocol_config_id);

CREATE TABLE public.device_external_io (
    device_id uuid PRIMARY KEY,
    link_id uuid NOT NULL,
    node_id uuid NOT NULL,
    protocol_config_id uuid NOT NULL REFERENCES public.protocol_config(id) ON DELETE RESTRICT,
    derived_config jsonb NOT NULL DEFAULT '{}',
    UNIQUE (device_id, node_id),
    FOREIGN KEY (device_id, link_id) REFERENCES public.device(id, link_id) ON UPDATE CASCADE ON DELETE CASCADE,
    FOREIGN KEY (link_id, node_id) REFERENCES public.link(id, edge_node_id) ON DELETE RESTRICT,
    CHECK (jsonb_typeof(derived_config) = 'object')
);

CREATE INDEX ON public.device_external_io (protocol_config_id, node_id);
CREATE INDEX ON public.device_external_io (link_id, node_id);

CREATE TABLE public.device_external_io_binding (
    device_id uuid NOT NULL,
    point_id uuid NOT NULL,
    node_id uuid NOT NULL REFERENCES public.edge_node(id) ON DELETE RESTRICT,
    kind varchar(2) NOT NULL,
    channel varchar(16) NOT NULL,
    PRIMARY KEY (device_id, point_id),
    UNIQUE (device_id, channel),
    FOREIGN KEY (device_id, node_id) REFERENCES public.device_external_io(device_id, node_id) ON DELETE CASCADE,
    CHECK ((kind = 'DI' AND channel ~ '^di[0-9]+$')
        OR (kind = 'DO' AND channel ~ '^do[0-9]+$')
        OR (kind = 'AI' AND channel ~ '^AI[0-9]+$'))
);

CREATE UNIQUE INDEX device_external_io_output_owner ON public.device_external_io_binding (node_id, channel) WHERE kind = 'DO';
CREATE INDEX ON public.device_external_io_binding (node_id);

CREATE VIEW public.device_model AS
SELECT d.id AS device_id, p.id, p.protocol, p.name, p.config, p.remark,
       p.created_by, p.created_at, p.updated_at, p.enabled, p.deleted_at
FROM public.device d JOIN public.protocol_config p ON p.id = d.protocol_config_id;
)sql";

} // namespace service::config::migrations::initial
