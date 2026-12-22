#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kEdge = R"sql(
CREATE TABLE public.edge_node_group (
    id uuid PRIMARY KEY,
    name varchar(100) NOT NULL,
    parent_id uuid REFERENCES public.edge_node_group(id) ON DELETE RESTRICT,
    status public.status_enum NOT NULL DEFAULT 'enabled',
    sort_order integer NOT NULL DEFAULT 0,
    remark varchar(500),
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (sort_order >= 0),
    CHECK (parent_id <> id)
);

CREATE UNIQUE INDEX idx_edge_node_group_name_active ON public.edge_node_group (name) WHERE deleted_at IS NULL;
CREATE INDEX idx_edge_node_group_parent ON public.edge_node_group (parent_id, sort_order) WHERE deleted_at IS NULL;

CREATE TABLE public.edge_node (
    id uuid PRIMARY KEY,
    platform_id uuid NOT NULL,
    imei varchar(15) NOT NULL,
    name varchar(100),
    model varchar(128) NOT NULL DEFAULT '',
    software_version varchar(32) NOT NULL DEFAULT '',
    hostname varchar(64) NOT NULL DEFAULT '',
    architecture varchar(32) NOT NULL DEFAULT '',
    openwrt_release varchar(64) NOT NULL DEFAULT '',
    enrollment_status varchar(20) NOT NULL DEFAULT 'pending',
    last_seen_at timestamptz,
    approved_by uuid REFERENCES public.sys_user(id) ON DELETE SET NULL,
    approved_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    status jsonb NOT NULL DEFAULT '{"log": {"level": "info"}, "config": {"state": "idle", "message": "", "activeVersion": 0, "desiredVersion": 0}, "outbox": {"bytes": 0, "records": 0}}',
    capability jsonb NOT NULL DEFAULT '{}',
    mobile jsonb NOT NULL DEFAULT '{}',
    group_id uuid REFERENCES public.edge_node_group(id) ON DELETE RESTRICT,
    sort_order integer NOT NULL DEFAULT 0,
    CHECK (jsonb_typeof(capability) = 'object'),
    CHECK (enrollment_status IN ('pending', 'approved')),
    CHECK (imei ~ '^[0-9]{15}$'),
    CHECK (jsonb_typeof(mobile) = 'object'),
    CHECK (sort_order >= 0),
    CHECK (jsonb_typeof(status) = 'object')
);

CREATE INDEX idx_edge_node_group_id ON public.edge_node (group_id);
CREATE UNIQUE INDEX idx_edge_node_platform_imei ON public.edge_node (platform_id, imei);
CREATE INDEX idx_edge_node_sort_order ON public.edge_node (sort_order, created_at DESC, id);
CREATE INDEX idx_edge_node_status_seen ON public.edge_node (enrollment_status, last_seen_at DESC);

CREATE TABLE public.edge_node_interface (
    node_id uuid NOT NULL REFERENCES public.edge_node(id) ON DELETE CASCADE,
    name varchar(32) NOT NULL,
    display_name varchar(64) NOT NULL DEFAULT '',
    mac varchar(17),
    is_up boolean NOT NULL DEFAULT false,
    is_bridge boolean NOT NULL DEFAULT false,
    ipv4 varchar(15),
    prefix_length integer,
    gateway varchar(15),
    bridge_ports jsonb NOT NULL DEFAULT '[]',
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (node_id, name),
    CHECK (jsonb_typeof(bridge_ports) = 'array'),
    CHECK (prefix_length BETWEEN 0 AND 32)
);

CREATE TABLE public.edge_node_network (
    node_id uuid NOT NULL REFERENCES public.edge_node(id) ON DELETE CASCADE,
    name varchar(32) NOT NULL,
    address_mode varchar(12) NOT NULL,
    device varchar(32) NOT NULL DEFAULT '',
    is_up boolean NOT NULL DEFAULT false,
    is_bridge boolean NOT NULL DEFAULT false,
    ipv4 varchar(15),
    prefix_length integer,
    gateway varchar(15),
    bridge_ports jsonb NOT NULL DEFAULT '[]',
    updated_at timestamptz NOT NULL DEFAULT now(),
    dhcp_server boolean,
    PRIMARY KEY (node_id, name),
    CHECK (address_mode IN ('dhcp', 'static', 'none')),
    CHECK (jsonb_typeof(bridge_ports) = 'array'),
    CHECK (prefix_length BETWEEN 0 AND 32)
);

CREATE TABLE public.edge_node_serial (
    node_id uuid NOT NULL REFERENCES public.edge_node(id) ON DELETE CASCADE,
    path varchar(96) NOT NULL,
    display_name varchar(64) NOT NULL DEFAULT '',
    available boolean NOT NULL DEFAULT false,
    rs485 boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (node_id, path)
);

CREATE TABLE public.edge_dtu (
    node_id uuid NOT NULL REFERENCES public.edge_node(id) ON DELETE CASCADE,
    channel_id uuid NOT NULL,
    config jsonb NOT NULL,
    wire_hex text NOT NULL,
    status jsonb NOT NULL DEFAULT '{}',
    PRIMARY KEY (node_id, channel_id),
    CHECK (jsonb_typeof(config) = 'object'),
    CHECK (wire_hex ~ '^[0-9a-f]+$')
);

CREATE TABLE public.edge_firmware (
    id uuid PRIMARY KEY,
    version varchar(64) NOT NULL,
    file_name varchar(255) NOT NULL,
    storage_path text NOT NULL,
    sha256 varchar(64) NOT NULL,
    size_bytes bigint NOT NULL,
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK (size_bytes BETWEEN 1 AND 134217728)
);

CREATE INDEX idx_edge_firmware_created ON public.edge_firmware (created_at DESC);

CREATE TABLE public.edge_task (
    id uuid PRIMARY KEY,
    node_id uuid NOT NULL REFERENCES public.edge_node(id) ON DELETE CASCADE,
    task_type varchar(30) NOT NULL,
    status varchar(20) NOT NULL DEFAULT 'pending',
    request jsonb NOT NULL DEFAULT '{}',
    result jsonb NOT NULL DEFAULT '{}',
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    CHECK (jsonb_typeof(request) = 'object'),
    CHECK (jsonb_typeof(result) = 'object'),
    CHECK (status IN ('pending', 'accepted', 'running', 'succeeded', 'failed')),
    CHECK (task_type IN ('network', 'firmware', 'modem', 'vpn', 'platform_upsert', 'platform_delete', 'io')),
    CHECK (task_type <> 'io' OR coalesce(request ->> 'channel', '') ~ '^do[0-9]+$')
);

CREATE UNIQUE INDEX edge_io_pending_channel ON public.edge_task (node_id, (request ->> 'channel'))
    WHERE task_type = 'io' AND status NOT IN ('succeeded', 'failed');
CREATE INDEX edge_io_pending_deadline ON public.edge_task (((request ->> 'startBeforeMs')::bigint))
    WHERE task_type = 'io' AND status = 'pending';
CREATE INDEX idx_edge_task_node_created ON public.edge_task (node_id, created_at DESC);
)sql";

} // namespace service::config::migrations::initial
