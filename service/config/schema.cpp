#include "service/config/schema.h"

#include <string>

#include "service/common/database/advisory_lock.h"
#include "service/common/live/live.message.h"

namespace service::config {

// 0001_initial 是全新安装基线，包含当前完整数据库结构与初始种子；后续结构变更按序追加。
// clang-format off
const std::vector<ruvia::db_migration> kSchemaMigrations{
    ruvia::db_migration({
        .id_ = "0001_initial",
        .sql_ = std::string(R"sql(DO $initial$
BEGIN
CREATE EXTENSION IF NOT EXISTS timescaledb WITH SCHEMA public;
EXECUTE format('ALTER DATABASE %I SET timezone TO %L', current_database(), 'UTC');

CREATE TYPE public.status_enum AS ENUM (
    'enabled',
    'disabled'
);

CREATE TABLE public.alert_evaluation_receipt (
    message_id uuid NOT NULL,
    device_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.alert_event_outbox (
    event_id uuid NOT NULL,
    event_type character varying(64) NOT NULL,
    rule_id uuid NOT NULL,
    device_id uuid NOT NULL,
    device_code character varying(255) DEFAULT ''::character varying NOT NULL,
    occurred_at_ms bigint NOT NULL,
    data jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.alert_input_state (
    device_id uuid NOT NULL,
    observed_at_ms bigint NOT NULL,
    message_id uuid NOT NULL,
    data jsonb NOT NULL,
    previous_data jsonb NOT NULL
);

CREATE TABLE public.alert_rule (
    id uuid NOT NULL,
    name character varying(128) NOT NULL,
    device_id uuid NOT NULL,
    severity character varying(20) NOT NULL,
    conditions jsonb NOT NULL,
    logic character varying(8) DEFAULT 'and'::character varying NOT NULL,
    silence_duration integer DEFAULT 300 NOT NULL,
    recovery_condition character varying(32) DEFAULT 'reverse'::character varying NOT NULL,
    recovery_wait_seconds integer DEFAULT 60 NOT NULL,
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    remark character varying(500),
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT alert_rule_conditions_check CHECK ((jsonb_typeof(conditions) = 'array'::text)),
    CONSTRAINT alert_rule_logic_check CHECK ((logic IN ('and', 'or'))),
    CONSTRAINT alert_rule_recovery_wait_seconds_check CHECK (((recovery_wait_seconds >= 0) AND (recovery_wait_seconds <= 86400))),
    CONSTRAINT alert_rule_severity_check CHECK ((severity IN ('critical', 'warning', 'info'))),
    CONSTRAINT alert_rule_silence_duration_check CHECK (((silence_duration >= 0) AND (silence_duration <= 86400)))
);

CREATE TABLE public.alert_rule_state (
    rule_id uuid NOT NULL,
    matched boolean DEFAULT false NOT NULL,
    recovery_started_at timestamp with time zone,
    last_evaluated_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.alert_rule_template (
    id uuid NOT NULL,
    name character varying(128) NOT NULL,
    category character varying(64),
    description character varying(500),
    severity character varying(20) NOT NULL,
    conditions jsonb NOT NULL,
    logic character varying(8) DEFAULT 'and'::character varying NOT NULL,
    silence_duration integer DEFAULT 300 NOT NULL,
    recovery_condition character varying(32) DEFAULT 'reverse'::character varying NOT NULL,
    recovery_wait_seconds integer DEFAULT 60 NOT NULL,
    applicable_protocols jsonb DEFAULT '[]'::jsonb NOT NULL,
    protocol_config_id uuid,
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT alert_rule_template_applicable_protocols_check CHECK ((jsonb_typeof(applicable_protocols) = 'array'::text)),
    CONSTRAINT alert_rule_template_conditions_check CHECK ((jsonb_typeof(conditions) = 'array'::text)),
    CONSTRAINT alert_rule_template_logic_check CHECK ((logic IN ('and', 'or'))),
    CONSTRAINT alert_rule_template_recovery_wait_seconds_check CHECK (((recovery_wait_seconds >= 0) AND (recovery_wait_seconds <= 86400))),
    CONSTRAINT alert_rule_template_severity_check CHECK ((severity IN ('critical', 'warning', 'info'))),
    CONSTRAINT alert_rule_template_silence_duration_check CHECK (((silence_duration >= 0) AND (silence_duration <= 86400)))
);

CREATE TABLE public.command_attempt (
    operation_id uuid NOT NULL,
    queue_key text NOT NULL,
    queue_kind text NOT NULL,
    payload jsonb NOT NULL,
    submitted_by text NOT NULL,
    node_id text DEFAULT ''::text NOT NULL,
    max_length integer NOT NULL,
    claimed_at timestamp with time zone,
    dispatched_at timestamp with time zone,
    sent_at timestamp with time zone,
    deadline timestamp with time zone DEFAULT (now() + '00:01:00'::interval) NOT NULL,
    CONSTRAINT command_attempt_max_length_check CHECK ((max_length > 0)),
    CONSTRAINT command_attempt_queue_kind_check CHECK ((queue_kind = ANY (ARRAY['stream'::text, 'list'::text])))
);

CREATE TABLE public.command_operation (
    id uuid NOT NULL,
    request_id uuid NOT NULL,
    ordinal integer NOT NULL,
    device_id uuid NOT NULL,
    device_code text NOT NULL,
    protocol text NOT NULL,
    status text NOT NULL,
    reason text DEFAULT ''::text NOT NULL,
    elements jsonb DEFAULT '[]'::jsonb NOT NULL,
    actual_values jsonb DEFAULT '[]'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    model_id uuid,
    CONSTRAINT command_operation_status_check CHECK ((status = ANY (ARRAY['ACCEPTED'::text, 'DISPATCHING'::text, 'AWAITING_RESULT'::text, 'SUCCEEDED'::text, 'REJECTED'::text, 'UNKNOWN'::text, 'READBACK_MISMATCH'::text, 'FAILED'::text])))
);

CREATE TABLE public.command_request (
    id uuid NOT NULL,
    actor text NOT NULL,
    idempotency_key uuid NOT NULL,
    device_id uuid NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.data_sync_rule (
    id uuid NOT NULL,
    name character varying(128) NOT NULL,
    source_device_id uuid NOT NULL,
    source_point_id character varying(64) NOT NULL,
    target_device_id uuid NOT NULL,
    target_point_id character varying(64) NOT NULL,
    expression character varying(512) DEFAULT 'x'::character varying NOT NULL,
    deadband double precision DEFAULT 0 NOT NULL,
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    lower_limit double precision,
    upper_limit double precision,
    CONSTRAINT ck_data_sync_rule_distinct_point CHECK (((source_device_id <> target_device_id) OR ((source_point_id)::text <> (target_point_id)::text))),
    CONSTRAINT ck_data_sync_rule_limits CHECK ((((lower_limit IS NULL) OR ((lower_limit > '-Infinity'::double precision) AND (lower_limit < 'Infinity'::double precision))) AND ((upper_limit IS NULL) OR ((upper_limit > '-Infinity'::double precision) AND (upper_limit < 'Infinity'::double precision))) AND ((lower_limit IS NULL) OR (upper_limit IS NULL) OR (lower_limit <= upper_limit)))),
    CONSTRAINT data_sync_rule_deadband_check CHECK (((deadband >= (0)::double precision) AND (deadband < 'Infinity'::double precision)))
);

CREATE TABLE public.data_sync_state (
    rule_id uuid NOT NULL,
    observed_at_ms bigint DEFAULT 0 NOT NULL,
    message_id uuid,
    source_value text,
    target_value text,
    command_id uuid,
    status character varying(16) DEFAULT 'IDLE'::character varying NOT NULL,
    error text DEFAULT ''::text NOT NULL,
    synced_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    clamped boolean DEFAULT false NOT NULL,
    CONSTRAINT data_sync_state_status_check CHECK ((status IN ('IDLE', 'SUBMITTED', 'FAILED')))
);

CREATE TABLE public.device (
    id uuid NOT NULL,
    name character varying(100) NOT NULL,
    link_id uuid NOT NULL,
    protocol_config_id uuid NOT NULL,
    group_id uuid,
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    protocol_params jsonb DEFAULT '{}'::jsonb NOT NULL,
    remark text,
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    protocol_address text NOT NULL,
    debug_enabled boolean DEFAULT false NOT NULL,
    CONSTRAINT ck_device_parameters CHECK (((NOT (protocol_params ? 'parameters'::text)) OR (jsonb_typeof((protocol_params -> 'parameters'::text)) = 'object'::text))),
    CONSTRAINT device_protocol_params_check CHECK ((jsonb_typeof(protocol_params) = 'object'::text))
);

CREATE TABLE public.device_data (
    report_time timestamp with time zone NOT NULL,
    acquisition_id uuid NOT NULL,
    device_id uuid NOT NULL,
    point_id text NOT NULL,
    link_id uuid NOT NULL,
    connection_id uuid NOT NULL,
    protocol text NOT NULL,
    source text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    model_id uuid,
    configuration_digest character varying(64),
    function_code text,
    point_name text DEFAULT ''::text NOT NULL,
    unit text DEFAULT ''::text NOT NULL,
    value_type text NOT NULL,
    quality text DEFAULT 'good'::text NOT NULL,
    value_int bigint,
    value_double double precision,
    value_bool boolean,
    value_text text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT device_data_protocol_check CHECK ((protocol = ANY (ARRAY['SL651'::text, 'Modbus'::text, 'S7'::text, 'MC'::text, 'FINS'::text, 'DLT645'::text, 'MQTT'::text, 'ExternalIO'::text]))),
    CONSTRAINT device_data_value_type_check CHECK ((value_type = ANY (ARRAY['number'::text, 'boolean'::text, 'string'::text, 'null'::text, 'json'::text, 'media'::text])))
);

CREATE TABLE public.device_data_acquisition (
    id uuid NOT NULL,
    report_time timestamp with time zone NOT NULL,
    device_id uuid NOT NULL,
    link_id uuid NOT NULL,
    connection_id uuid NOT NULL,
    protocol text NOT NULL,
    source text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    function_code text,
    raw_payload_hex jsonb DEFAULT '[]'::jsonb NOT NULL,
    model_id uuid,
    configuration_digest character varying(64),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT device_data_acquisition_protocol_check CHECK ((protocol = ANY (ARRAY['SL651'::text, 'Modbus'::text, 'S7'::text, 'MC'::text, 'FINS'::text, 'DLT645'::text, 'MQTT'::text, 'ExternalIO'::text]))),
    CONSTRAINT device_data_acquisition_raw_payload_hex_check CHECK ((jsonb_typeof(raw_payload_hex) = 'array'::text))
);

CREATE TABLE public.device_data_ingest_state (
    device_id uuid NOT NULL,
    last_observed_at timestamp with time zone,
    last_observed_id uuid,
    last_data jsonb,
    previous_data jsonb,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_device_data_ingest_observed_pair CHECK (((last_observed_at IS NULL) = (last_observed_id IS NULL)))
);

CREATE TABLE public.device_data_storage_state (
    device_id uuid NOT NULL,
    stream character varying(36) NOT NULL,
    last_stored_at timestamp with time zone NOT NULL
);

CREATE TABLE public.device_external_io (
    device_id uuid NOT NULL,
    link_id uuid NOT NULL,
    node_id uuid NOT NULL,
    protocol_config_id uuid NOT NULL,
    derived_config jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT device_external_io_derived_config_check CHECK ((jsonb_typeof(derived_config) = 'object'::text))
);

CREATE TABLE public.device_external_io_binding (
    device_id uuid NOT NULL,
    point_id uuid NOT NULL,
    node_id uuid NOT NULL,
    kind character varying(2) NOT NULL,
    channel character varying(16) NOT NULL,
    CONSTRAINT device_external_io_binding_channel_check CHECK (((((kind)::text = 'DI'::text) AND ((channel)::text ~ '^di[0-9]+$'::text)) OR ((((kind)::text = 'DO'::text) AND ((channel)::text ~ '^do[0-9]+$'::text)) OR (((kind)::text = 'AI'::text) AND ((channel)::text ~ '^AI[0-9]+$'::text))))),
    CONSTRAINT device_external_io_binding_kind_check CHECK ((kind IN ('DI', 'DO', 'AI')))
);

CREATE TABLE public.device_group (
    id uuid NOT NULL,
    name character varying(100) NOT NULL,
    parent_id uuid,
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    sort_order integer DEFAULT 0 NOT NULL,
    remark text,
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT device_group_sort_order_check CHECK ((sort_order >= 0))
);

CREATE TABLE public.device_latest_value (
    device_id uuid NOT NULL,
    element_id text NOT NULL,
    value jsonb NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    record_id uuid NOT NULL,
    sequence text DEFAULT ''::text NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.protocol_config (
    id uuid NOT NULL,
    protocol character varying(20) NOT NULL,
    name character varying(64) NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    config jsonb DEFAULT '{}'::jsonb NOT NULL,
    remark text,
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT ck_protocol_config_device_parameters CHECK ((NOT (config ? 'deviceParameters'::text))),
    CONSTRAINT ck_protocol_config_native_points CHECK (((NOT jsonb_path_exists(config, '$."registers"[*]?(exists (@."scale") || exists (@."offset"))'::jsonpath)) AND (NOT jsonb_path_exists(config, '$."areas"[*]?(exists (@."scale") || exists (@."offset"))'::jsonpath)) AND (NOT jsonb_path_exists(config, '$."points"[*]?(exists (@."scale") || exists (@."offset"))'::jsonpath)))),
    CONSTRAINT ck_protocol_config_no_poll_interval CHECK ((NOT (config ? 'pollInterval'::text))),
    CONSTRAINT ck_protocol_config_storage_policy CHECK (((NOT (config ? 'storageInterval'::text)) AND COALESCE(((config ->> 'storagePolicy'::text) = ANY (ARRAY['report'::text, 'change'::text])), false) AND
CASE jsonb_typeof((config -> 'storageIntervalSeconds'::text))
    WHEN 'number'::text THEN (((config -> 'storageIntervalSeconds'::text)::numeric BETWEEN 0 AND 86400) AND (scale((config -> 'storageIntervalSeconds'::text)::numeric) = 0))
    ELSE (NOT (config ? 'storageIntervalSeconds'::text))
END)),
    CONSTRAINT ck_protocol_parameter_definitions CHECK (((NOT (config ? 'parameters'::text)) OR (jsonb_typeof((config -> 'parameters'::text)) = 'array'::text))),
    CONSTRAINT protocol_config_config_check CHECK ((jsonb_typeof(config) = 'object'::text)),
    CONSTRAINT protocol_config_protocol_check CHECK ((protocol IN ('SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT', 'ExternalIO')))
);

CREATE TABLE public.edge_acquisition_calculation (
    node_id uuid NOT NULL,
    digest character varying(64) NOT NULL,
    device_id uuid NOT NULL,
    record_id uuid NOT NULL,
    observed_at_ms bigint NOT NULL,
    state jsonb NOT NULL
);

CREATE TABLE public.edge_acquisition_epoch (
    node_id uuid NOT NULL,
    epoch bigint DEFAULT 0 NOT NULL
);

CREATE TABLE public.edge_acquisition_sample (
    node_id uuid NOT NULL,
    digest character varying(64) NOT NULL,
    device_id uuid NOT NULL,
    record_id uuid NOT NULL,
    observed_at_ms bigint NOT NULL,
    payload jsonb NOT NULL
);

CREATE TABLE public.edge_acquisition_snapshot (
    node_id uuid NOT NULL,
    digest character varying(64) NOT NULL,
    revision bigint NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.edge_config_revision (
    node_id uuid NOT NULL,
    revision bigint NOT NULL,
    sha256 character varying(64) NOT NULL,
    item_count integer NOT NULL,
    status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    message character varying(256) DEFAULT ''::character varying NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT edge_config_revision_item_count_check CHECK (((item_count >= 0) AND (item_count <= 512))),
    CONSTRAINT edge_config_revision_revision_check CHECK ((revision > 0)),
    CONSTRAINT edge_config_revision_sha256_check CHECK (((sha256)::text ~ '^[0-9a-f]{64}$'::text)),
    CONSTRAINT edge_config_revision_status_check CHECK ((status IN ('pending', 'applied', 'rejected')))
);

CREATE TABLE public.edge_dtu (
    node_id uuid NOT NULL,
    channel_id uuid NOT NULL,
    config jsonb NOT NULL,
    wire_hex text NOT NULL,
    status jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT edge_dtu_config_check CHECK ((jsonb_typeof(config) = 'object'::text)),
    CONSTRAINT edge_dtu_wire_hex_check CHECK ((wire_hex ~ '^[0-9a-f]+$'::text))
);

CREATE TABLE public.edge_firmware (
    id uuid NOT NULL,
    version character varying(64) NOT NULL,
    file_name character varying(255) NOT NULL,
    storage_path text NOT NULL,
    sha256 character varying(64) NOT NULL,
    size_bytes bigint NOT NULL,
    download_token character varying(64) NOT NULL,
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT edge_firmware_size_bytes_check CHECK (((size_bytes > 0) AND (size_bytes <= 134217728)))
);

CREATE TABLE public.edge_node (
    id uuid NOT NULL,
    platform_id uuid NOT NULL,
    imei character varying(15) NOT NULL,
    name character varying(100),
    model character varying(128) DEFAULT ''::character varying NOT NULL,
    software_version character varying(32) DEFAULT ''::character varying NOT NULL,
    hostname character varying(64) DEFAULT ''::character varying NOT NULL,
    architecture character varying(32) DEFAULT ''::character varying NOT NULL,
    openwrt_release character varying(64) DEFAULT ''::character varying NOT NULL,
    enrollment_status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    last_seen_at timestamp with time zone,
    approved_by uuid,
    approved_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    network_config_version integer DEFAULT 0 NOT NULL,
    status jsonb DEFAULT '{"log": {"level": "info"}, "config": {"state": "idle", "message": "", "activeVersion": 0, "desiredVersion": 0}, "outbox": {"bytes": 0, "records": 0}}'::jsonb NOT NULL,
    capability jsonb DEFAULT '{}'::jsonb NOT NULL,
    mobile jsonb DEFAULT '{}'::jsonb NOT NULL,
    group_id uuid,
    sort_order integer DEFAULT 0 NOT NULL,
    CONSTRAINT edge_node_capability_check CHECK ((jsonb_typeof(capability) = 'object'::text)),
    CONSTRAINT edge_node_enrollment_status_check CHECK ((enrollment_status IN ('pending', 'approved'))),
    CONSTRAINT edge_node_imei_digits CHECK (((imei)::text ~ '^[0-9]{15}$'::text)),
    CONSTRAINT edge_node_mobile_check CHECK ((jsonb_typeof(mobile) = 'object'::text)),
    CONSTRAINT edge_node_network_config_version_check CHECK (((network_config_version >= 0) AND (network_config_version <= 100))),
    CONSTRAINT edge_node_sort_order_check CHECK ((sort_order >= 0)),
    CONSTRAINT edge_node_status_check CHECK ((jsonb_typeof(status) = 'object'::text))
);

CREATE TABLE public.edge_node_group (
    id uuid NOT NULL,
    name character varying(100) NOT NULL,
    parent_id uuid,
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    sort_order integer DEFAULT 0 NOT NULL,
    remark character varying(500),
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT edge_node_group_sort_order_check CHECK ((sort_order >= 0))
);

CREATE TABLE public.edge_node_interface (
    node_id uuid NOT NULL,
    name character varying(32) NOT NULL,
    display_name character varying(64) DEFAULT ''::character varying NOT NULL,
    mac character varying(17),
    is_up boolean DEFAULT false NOT NULL,
    is_bridge boolean DEFAULT false NOT NULL,
    ipv4 character varying(15),
    prefix_length integer,
    gateway character varying(15),
    bridge_ports jsonb DEFAULT '[]'::jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT edge_node_interface_bridge_ports_check CHECK ((jsonb_typeof(bridge_ports) = 'array'::text)),
    CONSTRAINT edge_node_interface_prefix_length_check CHECK (((prefix_length >= 0) AND (prefix_length <= 32)))
);

CREATE TABLE public.edge_node_network (
    node_id uuid NOT NULL,
    name character varying(32) NOT NULL,
    address_mode character varying(12) NOT NULL,
    device character varying(32) DEFAULT ''::character varying NOT NULL,
    is_up boolean DEFAULT false NOT NULL,
    is_bridge boolean DEFAULT false NOT NULL,
    ipv4 character varying(15),
    prefix_length integer,
    gateway character varying(15),
    bridge_ports jsonb DEFAULT '[]'::jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    dhcp_server boolean,
    CONSTRAINT edge_node_network_address_mode_check CHECK ((address_mode IN ('dhcp', 'static', 'none'))),
    CONSTRAINT edge_node_network_bridge_ports_check CHECK ((jsonb_typeof(bridge_ports) = 'array'::text)),
    CONSTRAINT edge_node_network_prefix_length_check CHECK (((prefix_length >= 0) AND (prefix_length <= 32)))
);

CREATE TABLE public.edge_node_platform (
    node_id uuid NOT NULL,
    platform_id uuid NOT NULL,
    name character varying(32) NOT NULL,
    base_url character varying(255) NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    priority integer DEFAULT 100 NOT NULL,
    reconnect_interval_sec integer DEFAULT 5 NOT NULL,
    outbox_max_bytes integer DEFAULT 262144 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    status jsonb DEFAULT '{"state": "pending", "message": ""}'::jsonb NOT NULL,
    CONSTRAINT edge_node_platform_outbox_max_bytes_check CHECK (((outbox_max_bytes >= 16384) AND (outbox_max_bytes <= 8388608))),
    CONSTRAINT edge_node_platform_priority_check CHECK (((priority >= 0) AND (priority <= 65535))),
    CONSTRAINT edge_node_platform_reconnect_interval_sec_check CHECK (((reconnect_interval_sec >= 1) AND (reconnect_interval_sec <= 3600))),
    CONSTRAINT edge_node_platform_status_check CHECK ((jsonb_typeof(status) = 'object'::text))
);

CREATE TABLE public.edge_node_serial (
    node_id uuid NOT NULL,
    path character varying(96) NOT NULL,
    display_name character varying(64) DEFAULT ''::character varying NOT NULL,
    available boolean DEFAULT false NOT NULL,
    rs485 boolean DEFAULT false NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.edge_task (
    id uuid NOT NULL,
    node_id uuid NOT NULL,
    task_type character varying(30) NOT NULL,
    status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    request jsonb DEFAULT '{}'::jsonb NOT NULL,
    result jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT edge_task_request_check CHECK ((jsonb_typeof(request) = 'object'::text)),
    CONSTRAINT edge_task_result_check CHECK ((jsonb_typeof(result) = 'object'::text)),
    CONSTRAINT edge_task_status_check CHECK ((status IN ('pending', 'accepted', 'running', 'succeeded', 'failed'))),
    CONSTRAINT edge_task_task_type_check CHECK ((task_type IN ('network', 'firmware', 'modem', 'vpn', 'platform_upsert', 'platform_delete', 'io')))
);

CREATE TABLE public.gb28181_channel (
    device_id character varying(128) NOT NULL,
    id character varying(128) NOT NULL,
    name character varying(255) DEFAULT ''::character varying NOT NULL,
    manufacturer character varying(255) DEFAULT ''::character varying NOT NULL,
    online boolean DEFAULT false NOT NULL,
    ptz_type integer DEFAULT '-1'::integer NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    custom_name character varying(255)
);

CREATE TABLE public.gb28181_device (
    id character varying(128) NOT NULL,
    name character varying(255) DEFAULT ''::character varying NOT NULL,
    manufacturer character varying(255) DEFAULT ''::character varying NOT NULL,
    remote_address character varying(255) DEFAULT ''::character varying NOT NULL,
    registration_source character varying(32) DEFAULT 'sip'::character varying NOT NULL,
    online boolean DEFAULT false NOT NULL,
    last_seen_at timestamp with time zone NOT NULL,
    mapped_device_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    custom_name character varying(255),
    projection_cursor numeric(40,0) DEFAULT 0 NOT NULL
);

CREATE TABLE public.gb28181_stream (
    app character varying(128) NOT NULL,
    stream character varying(255) NOT NULL,
    schema character varying(32) NOT NULL,
    online boolean DEFAULT false NOT NULL,
    reader_count integer DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    projection_cursor numeric(40,0) DEFAULT 0 NOT NULL,
    CONSTRAINT gb28181_stream_reader_count_check CHECK ((reader_count >= 0))
);

CREATE TABLE public.link (
    id uuid NOT NULL,
    name character varying(100) NOT NULL,
    protocol character varying(20) NOT NULL,
    endpoint jsonb NOT NULL,
    execution character varying(16) NOT NULL,
    edge_node_id uuid,
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    debug_enabled boolean DEFAULT false NOT NULL,
    CONSTRAINT ck_link_endpoint CHECK (((((execution)::text = 'collector'::text) AND (edge_node_id IS NULL) AND ((endpoint ->> 'transport'::text) = 'tcp'::text) AND ((endpoint ->> 'mode'::text) = ANY (ARRAY['TCP Server'::text, 'TCP Client'::text])) AND (COALESCE(jsonb_typeof((endpoint -> 'targets'::text)), 'array'::text) = 'array'::text) AND ((((endpoint ->> 'mode'::text) = 'TCP Server'::text) AND ((endpoint ->> 'ip'::text) = '0.0.0.0'::text) AND (COALESCE((endpoint ->> 'port'::text), ''::text) ~ '^[0-9]+$'::text) AND ((((endpoint ->> 'port'::text))::integer >= 1) AND (((endpoint ->> 'port'::text))::integer <= 65535)) AND (jsonb_array_length(COALESCE((endpoint -> 'targets'::text), '[]'::jsonb)) = 0)) OR (((endpoint ->> 'mode'::text) = 'TCP Client'::text) AND (COALESCE((endpoint ->> 'ip'::text), ''::text) = ''::text) AND (COALESCE(((endpoint ->> 'port'::text))::integer, 0) = 0) AND (jsonb_array_length(COALESCE((endpoint -> 'targets'::text), '[]'::jsonb)) > 0)))) OR (((execution)::text = 'edge'::text) AND (edge_node_id IS NOT NULL) AND (COALESCE((endpoint ->> 'interface'::text), ''::text) <> ''::text) AND (((endpoint ->> 'transport'::text) = 'serial'::text) OR (((endpoint ->> 'transport'::text) = 'tcp'::text) AND ((endpoint ->> 'mode'::text) = ANY (ARRAY['TCP Server'::text, 'TCP Client'::text])) AND (COALESCE((endpoint ->> 'ip'::text), ''::text) <> ''::text) AND (COALESCE((endpoint ->> 'port'::text), ''::text) ~ '^[0-9]+$'::text) AND ((((endpoint ->> 'port'::text))::integer >= 1) AND (((endpoint ->> 'port'::text))::integer <= 65535))))) OR (((execution)::text = 'edge'::text) AND (edge_node_id IS NOT NULL) AND ((protocol)::text = 'ExternalIO'::text) AND (endpoint = '{"transport": "io"}'::jsonb)))),
    CONSTRAINT link_endpoint_check CHECK ((jsonb_typeof(endpoint) = 'object'::text)),
    CONSTRAINT link_execution_check CHECK ((execution IN ('collector', 'edge'))),
    CONSTRAINT link_external_io_endpoint_check CHECK ((((protocol)::text <> 'ExternalIO'::text) OR (((execution)::text = 'edge'::text) AND (endpoint = '{"transport": "io"}'::jsonb)))),
    CONSTRAINT link_mqtt_client_check CHECK ((((protocol)::text <> 'MQTT'::text) OR ((((execution)::text = 'collector'::text) AND ((endpoint ->> 'mode'::text) = 'TCP Client'::text)) IS TRUE))),
    CONSTRAINT link_protocol_check CHECK ((protocol IN ('SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT', 'ExternalIO')))
);

CREATE TABLE public.open_access_key (
    id uuid NOT NULL,
    name character varying(64) NOT NULL,
    access_key_prefix character varying(16) NOT NULL,
    access_key_hash character varying(64) NOT NULL,
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    scopes jsonb DEFAULT '[]'::jsonb NOT NULL,
    expires_at timestamp with time zone,
    last_used_at timestamp with time zone,
    last_used_ip character varying(64),
    remark character varying(200),
    created_by uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT open_access_key_scopes_check CHECK ((jsonb_typeof(scopes) = 'array'::text))
);

CREATE TABLE public.open_access_key_device (
    access_key_id uuid NOT NULL,
    device_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.open_access_log (
    id uuid NOT NULL,
    access_key_id uuid,
    webhook_id uuid,
    direction character varying(20) NOT NULL,
    action character varying(50) NOT NULL,
    event_type character varying(100),
    status character varying(20) NOT NULL,
    http_method character varying(10),
    target text,
    request_ip character varying(64),
    http_status integer,
    device_id uuid,
    device_code character varying(100),
    message text,
    request_payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    response_payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    mqtt_id uuid,
    CONSTRAINT open_access_log_direction_check CHECK ((direction IN ('pull', 'push'))),
    CONSTRAINT open_access_log_request_payload_check CHECK ((jsonb_typeof(request_payload) = 'object'::text)),
    CONSTRAINT open_access_log_response_payload_check CHECK ((jsonb_typeof(response_payload) = 'object'::text)),
    CONSTRAINT open_access_log_status_check CHECK ((status IN ('success', 'failed')))
);

CREATE TABLE public.open_alert_record (
    id uuid NOT NULL,
    rule_id uuid,
    device_id uuid NOT NULL,
    severity character varying(20) NOT NULL,
    status character varying(20) NOT NULL,
    message text NOT NULL,
    detail jsonb DEFAULT '{}'::jsonb NOT NULL,
    triggered_at timestamp with time zone NOT NULL,
    resolved_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    acknowledged_at timestamp with time zone,
    acknowledged_by uuid,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT open_alert_record_detail_check CHECK ((jsonb_typeof(detail) = 'object'::text))
);

CREATE TABLE public.open_mqtt (
    id uuid NOT NULL,
    access_key_id uuid NOT NULL,
    name character varying(64) NOT NULL,
    broker_url text NOT NULL,
    username text,
    password text,
    status text DEFAULT 'enabled'::text NOT NULL,
    event_types jsonb DEFAULT '["device.data.reported"]'::jsonb NOT NULL,
    timeout_seconds integer DEFAULT 5 NOT NULL,
    last_triggered_at timestamp with time zone,
    last_success_at timestamp with time zone,
    last_failure_at timestamp with time zone,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT open_mqtt_status_check CHECK ((status = ANY (ARRAY['enabled'::text, 'disabled'::text]))),
    CONSTRAINT open_mqtt_timeout_check CHECK (((timeout_seconds >= 1) AND (timeout_seconds <= 30)))
);

CREATE TABLE public.open_webhook (
    id uuid NOT NULL,
    access_key_id uuid NOT NULL,
    name character varying(64) NOT NULL,
    url text NOT NULL,
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    secret text,
    headers jsonb DEFAULT '{}'::jsonb NOT NULL,
    event_types jsonb DEFAULT '["device.data.reported"]'::jsonb NOT NULL,
    timeout_seconds integer DEFAULT 5 NOT NULL,
    last_triggered_at timestamp with time zone,
    last_success_at timestamp with time zone,
    last_failure_at timestamp with time zone,
    last_http_status integer,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    skip_tls_verify boolean DEFAULT false NOT NULL,
    CONSTRAINT open_webhook_event_types_check CHECK ((jsonb_typeof(event_types) = 'array'::text)),
    CONSTRAINT open_webhook_headers_check CHECK ((jsonb_typeof(headers) = 'object'::text)),
    CONSTRAINT open_webhook_timeout_seconds_check CHECK (((timeout_seconds >= 1) AND (timeout_seconds <= 30)))
);

CREATE TABLE public.outbox_consumer_receipt (
    consumer_name character varying(150) NOT NULL,
    event_id uuid NOT NULL,
    processed_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.outbox_event (
    id uuid NOT NULL,
    event_type character varying(100) NOT NULL,
    aggregate_type character varying(100) NOT NULL,
    aggregate_id text NOT NULL,
    action character varying(50) NOT NULL,
    schema_version integer NOT NULL,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    occurred_at timestamp with time zone DEFAULT now() NOT NULL,
    available_at timestamp with time zone DEFAULT now() NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    published_at timestamp with time zone,
    dead_lettered_at timestamp with time zone
);

CREATE TABLE public.security_audit_log (
    id uuid NOT NULL,
    actor_user_id uuid,
    action character varying(100) NOT NULL,
    resource_type character varying(50) NOT NULL,
    resource_id uuid,
    outcome character varying(20) NOT NULL,
    reason text,
    details jsonb DEFAULT '{}'::jsonb NOT NULL,
    occurred_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT security_audit_log_details_check CHECK ((jsonb_typeof(details) = 'object'::text)),
    CONSTRAINT security_audit_log_outcome_check CHECK ((outcome IN ('success', 'denied', 'failed')))
);

CREATE TABLE public.sys_auth_session (
    id uuid NOT NULL,
    user_id uuid NOT NULL,
    refresh_token_hash character varying(64) NOT NULL,
    token_version bigint DEFAULT 0 NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    revoked_at timestamp with time zone,
    client_ip text DEFAULT ''::text NOT NULL,
    user_agent text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.sys_department (
    id uuid NOT NULL,
    name character varying(100) NOT NULL,
    code character varying(50),
    parent_id uuid,
    materialized_path text DEFAULT '/'::text NOT NULL,
    leader_id uuid,
    phone character varying(20),
    email character varying(100),
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    sort_order integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone
);

CREATE TABLE public.sys_resource_grant (
    id uuid NOT NULL,
    subject_type character varying(16) NOT NULL,
    subject_id uuid NOT NULL,
    resource_type character varying(32) NOT NULL,
    resource_id character varying(128) NOT NULL,
    actions jsonb DEFAULT '["read"]'::jsonb NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sys_resource_grant_actions_check CHECK ((jsonb_typeof(actions) = 'array'::text)),
    CONSTRAINT sys_resource_grant_resource_type_check CHECK ((resource_type IN ('device', 'device_group', 'link', 'edge_node', 'open_access_key', 'open_webhook', 'sync_task', 'alert_rule', 'gb_device', 'vpn_network'))),
    CONSTRAINT sys_resource_grant_subject_type_check CHECK ((subject_type IN ('user', 'dept')))
);

CREATE TABLE public.sys_role (
    id uuid NOT NULL,
    name character varying(50) NOT NULL,
    code character varying(50) NOT NULL,
    description character varying(255),
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    sort_order integer DEFAULT 0 NOT NULL,
    permissions jsonb DEFAULT '[]'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT sys_role_permissions_check CHECK ((jsonb_typeof(permissions) = 'array'::text))
);

CREATE TABLE public.sys_user (
    id uuid NOT NULL,
    username character varying(50) NOT NULL,
    password_hash character varying(255) NOT NULL,
    nickname character varying(100),
    email character varying(100),
    phone character varying(20),
    avatar character varying(255),
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    department_id uuid,
    token_version bigint DEFAULT 0 NOT NULL,
    profile jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    CONSTRAINT sys_user_profile_check CHECK ((jsonb_typeof(profile) = 'object'::text))
);

CREATE TABLE public.sys_user_role (
    id uuid NOT NULL,
    user_id uuid NOT NULL,
    role_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.vpn_network (
    id uuid NOT NULL,
    name character varying(100) NOT NULL,
    overlay_cidr character varying(18) NOT NULL,
    hub_public_key character varying(64) DEFAULT ''::character varying NOT NULL,
    hub_endpoint character varying(255) DEFAULT ''::character varying NOT NULL,
    hub_listen_port integer DEFAULT 51820 NOT NULL,
    status public.status_enum DEFAULT 'enabled'::public.status_enum NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    hub_private_key text DEFAULT ''::text NOT NULL,
    CONSTRAINT vpn_network_hub_listen_port_check CHECK (((hub_listen_port >= 1) AND (hub_listen_port <= 65535)))
);

CREATE TABLE public.vpn_peer (
    id uuid NOT NULL,
    network_id uuid NOT NULL,
    peer_type character varying(16) NOT NULL,
    edge_node_id uuid,
    user_id uuid,
    name character varying(100) NOT NULL,
    public_key character varying(64) DEFAULT ''::character varying NOT NULL,
    assigned_ipv4 inet NOT NULL,
    allowed_routes jsonb DEFAULT '[]'::jsonb NOT NULL,
    status character varying(16) DEFAULT 'active'::character varying NOT NULL,
    config_revision bigint DEFAULT 1 NOT NULL,
    last_handshake_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    revoked_at timestamp with time zone,
    client_managed boolean DEFAULT false NOT NULL,
    CONSTRAINT ck_vpn_peer_subject CHECK (((((peer_type)::text = 'edge'::text) AND (edge_node_id IS NOT NULL) AND (user_id IS NULL)) OR (((peer_type)::text = 'windows'::text) AND (edge_node_id IS NULL) AND (user_id IS NOT NULL)))),
    CONSTRAINT vpn_peer_allowed_routes_check CHECK ((jsonb_typeof(allowed_routes) = 'array'::text)),
    CONSTRAINT vpn_peer_peer_type_check CHECK ((peer_type IN ('windows', 'edge'))),
    CONSTRAINT vpn_peer_status_check CHECK ((status IN ('pending', 'active', 'revoked')))
);

CREATE TABLE public.vpn_peer_edge_selection (
    peer_id uuid NOT NULL,
    edge_node_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.vpn_route (
    id uuid NOT NULL,
    network_id uuid NOT NULL,
    edge_peer_id uuid NOT NULL,
    lan_interface character varying(32) NOT NULL,
    target_cidr character varying(18) NOT NULL,
    virtual_cidr character varying(18) NOT NULL,
    mode character varying(16) DEFAULT 'nat'::character varying NOT NULL,
    nat_mode character varying(16) DEFAULT 'masquerade'::character varying NOT NULL,
    status character varying(16) DEFAULT 'active'::character varying NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    last_error text DEFAULT ''::text NOT NULL,
    created_by uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ck_vpn_route_mode_nat CHECK (((((mode)::text = 'nat'::text) AND ((nat_mode)::text = 'masquerade'::text)) OR (((mode)::text = 'routed'::text) AND ((nat_mode)::text = 'none'::text)))),
    CONSTRAINT vpn_route_mode_check CHECK ((mode IN ('nat', 'routed'))),
    CONSTRAINT vpn_route_nat_mode_check CHECK ((nat_mode IN ('masquerade', 'none'))),
    CONSTRAINT vpn_route_status_check CHECK ((status IN ('active', 'error', 'disabled')))
);

CREATE FUNCTION public.advance_acquisition_epoch_device() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF (ROW("old"."name", "old"."link_id", "old"."protocol_config_id", "old"."protocol_params", "old"."protocol_address", "old"."status", "old"."deleted_at") IS NOT DISTINCT FROM ROW("new"."name", "new"."link_id", "new"."protocol_config_id", "new"."protocol_params", "new"."protocol_address", "new"."status", "new"."deleted_at")) THEN
RETURN NULL;
END IF;
INSERT INTO "edge_acquisition_epoch" ("node_id") SELECT DISTINCT "node_id" FROM (SELECT "edge_node_id" FROM "link" WHERE (("id" IN ("old"."link_id", "new"."link_id")) AND ("edge_node_id" IS NOT NULL))) AS "affected" ("node_id") WHERE ("node_id" IS NOT NULL) ON CONFLICT ("node_id") DO UPDATE SET "epoch" = ("edge_acquisition_epoch"."epoch" + 1);
RETURN NULL;
END$$;

CREATE FUNCTION public.advance_acquisition_epoch_device_external_io() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF (ROW("old"."device_id", "old"."link_id", "old"."node_id", "old"."protocol_config_id", "old"."derived_config") IS NOT DISTINCT FROM ROW("new"."device_id", "new"."link_id", "new"."node_id", "new"."protocol_config_id", "new"."derived_config")) THEN
RETURN NULL;
END IF;
INSERT INTO "edge_acquisition_epoch" ("node_id") SELECT DISTINCT "node_id" FROM (VALUES ("old"."node_id"), ("new"."node_id")) AS "affected" ("node_id") WHERE ("node_id" IS NOT NULL) ON CONFLICT ("node_id") DO UPDATE SET "epoch" = ("edge_acquisition_epoch"."epoch" + 1);
RETURN NULL;
END$$;

CREATE FUNCTION public.advance_acquisition_epoch_device_external_io_binding() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF (ROW("old"."device_id", "old"."point_id", "old"."node_id", "old"."kind", "old"."channel") IS NOT DISTINCT FROM ROW("new"."device_id", "new"."point_id", "new"."node_id", "new"."kind", "new"."channel")) THEN
RETURN NULL;
END IF;
INSERT INTO "edge_acquisition_epoch" ("node_id") SELECT DISTINCT "node_id" FROM (VALUES ("old"."node_id"), ("new"."node_id")) AS "affected" ("node_id") WHERE ("node_id" IS NOT NULL) ON CONFLICT ("node_id") DO UPDATE SET "epoch" = ("edge_acquisition_epoch"."epoch" + 1);
RETURN NULL;
END$$;

CREATE FUNCTION public.advance_acquisition_epoch_edge_dtu() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF (ROW("old"."node_id", "old"."channel_id", "old"."config", "old"."wire_hex") IS NOT DISTINCT FROM ROW("new"."node_id", "new"."channel_id", "new"."config", "new"."wire_hex")) THEN
RETURN NULL;
END IF;
INSERT INTO "edge_acquisition_epoch" ("node_id") SELECT DISTINCT "node_id" FROM (VALUES ("old"."node_id"), ("new"."node_id")) AS "affected" ("node_id") WHERE ("node_id" IS NOT NULL) ON CONFLICT ("node_id") DO UPDATE SET "epoch" = ("edge_acquisition_epoch"."epoch" + 1);
RETURN NULL;
END$$;

CREATE FUNCTION public.advance_acquisition_epoch_link() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF (ROW("old"."name", "old"."protocol", "old"."endpoint", "old"."execution", "old"."edge_node_id", "old"."status", "old"."debug_enabled", "old"."deleted_at") IS NOT DISTINCT FROM ROW("new"."name", "new"."protocol", "new"."endpoint", "new"."execution", "new"."edge_node_id", "new"."status", "new"."debug_enabled", "new"."deleted_at")) THEN
RETURN NULL;
END IF;
INSERT INTO "edge_acquisition_epoch" ("node_id") SELECT DISTINCT "node_id" FROM (VALUES ("old"."edge_node_id"), ("new"."edge_node_id")) AS "affected" ("node_id") WHERE ("node_id" IS NOT NULL) ON CONFLICT ("node_id") DO UPDATE SET "epoch" = ("edge_acquisition_epoch"."epoch" + 1);
RETURN NULL;
END$$;

CREATE FUNCTION public.advance_acquisition_epoch_protocol_config() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF (ROW("old"."protocol", "old"."name", "old"."config", "old"."enabled", "old"."deleted_at") IS NOT DISTINCT FROM ROW("new"."protocol", "new"."name", "new"."config", "new"."enabled", "new"."deleted_at")) THEN
RETURN NULL;
END IF;
INSERT INTO "edge_acquisition_epoch" ("node_id") SELECT DISTINCT "node_id" FROM (SELECT DISTINCT "l"."edge_node_id" FROM "link" AS "l" INNER JOIN "device" AS "d" ON ("d"."link_id" = "l"."id") LEFT JOIN "device_external_io" AS "s" ON ("s"."device_id" = "d"."id") WHERE ((("d"."protocol_config_id" IN ("old"."id", "new"."id")) OR ("s"."protocol_config_id" IN ("old"."id", "new"."id"))) AND ("l"."edge_node_id" IS NOT NULL))) AS "affected" ("node_id") WHERE ("node_id" IS NOT NULL) ON CONFLICT ("node_id") DO UPDATE SET "epoch" = ("edge_acquisition_epoch"."epoch" + 1);
RETURN NULL;
END$$;

CREATE FUNCTION public.bind_device_channel() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE channel link%ROWTYPE; model_protocol TEXT; model_config JSONB; registration TEXT; identity_value JSONB;
BEGIN
  SELECT * INTO STRICT channel FROM link WHERE id=NEW.link_id FOR SHARE;
  IF NEW.deleted_at IS NULL AND channel.deleted_at IS NOT NULL THEN RAISE EXCEPTION 'Cannot bind a deleted channel'; END IF;
  SELECT protocol,config INTO STRICT model_protocol,model_config FROM protocol_config WHERE id=NEW.protocol_config_id FOR SHARE;
  IF model_protocol<>channel.protocol THEN RAISE EXCEPTION 'Channel and model protocols differ'; END IF;
  IF channel.execution='edge' THEN
    NEW.protocol_params := jsonb_set(NEW.protocol_params,'{registration}','{"mode":"OFF"}');
    IF channel.protocol='Modbus' THEN NEW.protocol_params := jsonb_set(NEW.protocol_params,'{modbus_mode}',to_jsonb(CASE WHEN channel.endpoint->>'transport'='serial' THEN 'RTU'::text ELSE 'TCP'::text END)); END IF;
  END IF;
  registration := CASE upper(COALESCE(NEW.protocol_params#>>'{registration,mode}','OFF')) WHEN 'OFF' THEN ''
    WHEN 'HEX' THEN 'HEX:' || upper(regexp_replace(COALESCE(NEW.protocol_params#>>'{registration,content}',''),'\s','','g'))
    ELSE 'ASCII:' || COALESCE(NEW.protocol_params#>>'{registration,content}','') END;
  IF channel.protocol='MQTT' THEN
    identity_value := NEW.protocol_params#>ARRAY['parameters',model_config->>'identityProperty'];
    IF NEW.deleted_at IS NULL AND (jsonb_typeof(identity_value) IS DISTINCT FROM 'string' OR identity_value#>>'{}'='') THEN
      RAISE EXCEPTION 'MQTT device identifier property is required' USING ERRCODE='23514';
    END IF;
  END IF;
  NEW.protocol_address := CASE channel.protocol
    WHEN 'SL651' THEN NEW.protocol_params->>'device_code'
    WHEN 'MQTT' THEN jsonb_build_array(COALESCE(NEW.protocol_params->>'target_id',''),identity_value#>>'{}')::text
    WHEN 'DLT645' THEN jsonb_build_array(COALESCE(NEW.protocol_params->>'target_id',''),registration,NEW.protocol_params->>'device_code')::text
    WHEN 'Modbus' THEN jsonb_build_array(COALESCE(NEW.protocol_params->>'target_id',''),registration,COALESCE((NEW.protocol_params->>'slave_id')::integer,1))::text
    ELSE jsonb_build_array(COALESCE(NEW.protocol_params->>'target_id',''),registration)::text END;
  RETURN NEW;
END $$;

CREATE FUNCTION public.guard_device_external_io() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF (NOT EXISTS (SELECT 1 FROM "device" AS "d" INNER JOIN "link" AS "l" ON ("l"."id" = "d"."link_id") INNER JOIN "protocol_config" AS "p" ON ("p"."id" = "new"."protocol_config_id") WHERE (((((((((("d"."id" = "new"."device_id") AND ("d"."link_id" = "new"."link_id")) AND ("l"."edge_node_id" = "new"."node_id")) AND ("d"."deleted_at" IS NULL)) AND ("l"."deleted_at" IS NULL)) AND ("p"."deleted_at" IS NULL)) AND ("l"."execution" = E'edge')) AND ("l"."edge_node_id" IS NOT NULL)) AND ("p"."protocol" = E'ExternalIO')) AND "p"."enabled") FOR SHARE)) THEN
RAISE EXCEPTION USING MESSAGE = E'external IO requires an active IO model and an edge device', ERRCODE = E'23514';
END IF;
RETURN "new";
END$$;

CREATE FUNCTION public.guard_device_external_io_binding() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF (NOT EXISTS (SELECT 1 FROM "device_external_io" AS "s" INNER JOIN "protocol_config" AS "p" ON ("p"."id" = "s"."protocol_config_id") INNER JOIN "edge_node" AS "n" ON ("n"."id" = "s"."node_id") CROSS JOIN LATERAL "jsonb_array_elements"(("p"."config" -> E'points')) AS "point" ("value") CROSS JOIN LATERAL "jsonb_array_elements"((("n"."capability" -> E'externalIo') -> E'channels')) AS "channel" ("value") WHERE ((((((((("s"."device_id" = "new"."device_id") AND ("s"."node_id" = "new"."node_id")) AND CAST((("n"."capability" -> E'externalIo') -> E'supported') AS BOOLEAN)) AND (CAST(("point"."value" ->> E'id') AS UUID) = "new"."point_id")) AND (("point"."value" ->> E'kind') = "new"."kind")) AND (("point"."value" ->> E'channel') = "new"."channel")) AND (("channel"."value" ->> E'kind') = "new"."kind")) AND (("channel"."value" ->> E'channel') = "new"."channel")) AND (("new"."kind" <> E'DO') OR CAST(("channel"."value" -> E'controllable') AS BOOLEAN))))) THEN
RAISE EXCEPTION USING MESSAGE = E'external IO mapping must match its scheme and edge capabilities', ERRCODE = E'23514';
END IF;
RETURN "new";
END$$;

CREATE FUNCTION public.guard_device_external_io_node() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF ("new"."deleted_at" IS NOT NULL) THEN
DELETE FROM "device_external_io" WHERE ("device_id" = "new"."id");
ELSE
IF (("old"."link_id" IS DISTINCT FROM "new"."link_id") AND EXISTS (SELECT 1 FROM "device_external_io" WHERE ("device_id" = "new"."id"))) THEN
IF (NOT EXISTS (SELECT 1 FROM "link" AS "previous" INNER JOIN "link" AS "target" ON ("target"."id" = "new"."link_id") WHERE (((("previous"."id" = "old"."link_id") AND ("previous"."edge_node_id" = "target"."edge_node_id")) AND ("target"."execution" = E'edge')) AND ("target"."deleted_at" IS NULL)) FOR SHARE)) THEN
RAISE EXCEPTION USING MESSAGE = E'remove external IO before changing the edge node', ERRCODE = E'23514';
END IF;
END IF;
END IF;
RETURN "new";
END$$;

CREATE FUNCTION public.guard_edge_io_control_ownership() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
 PERFORM pg_advisory_xact_lock()sql" + std::to_string(service::message::lock::kAcquisitionConfiguration) + R"sql();
 IF TG_TABLE_NAME='edge_task' THEN
  IF NEW.task_type='io' AND EXISTS(SELECT 1 FROM device_external_io_binding
    WHERE node_id=NEW.node_id AND channel=NEW.request->>'channel') THEN
   RAISE EXCEPTION 'IO channel is assigned to a device' USING ERRCODE='23514';
  END IF;
 ELSE
  IF EXISTS(SELECT 1 FROM edge_task WHERE node_id=NEW.node_id AND task_type='io'
    AND request->>'channel'=NEW.channel AND status NOT IN ('succeeded','failed')) THEN
   RAISE EXCEPTION 'IO channel has an unfinished node control' USING ERRCODE='23514';
  END IF;
 END IF;
 RETURN NEW;
END $$;

CREATE FUNCTION public.guard_external_io_protocol() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF ((("new"."protocol" <> E'ExternalIO') OR ((NOT "new"."enabled") OR ("new"."deleted_at" IS NOT NULL))) AND EXISTS (SELECT 1 FROM "device_external_io" WHERE ("protocol_config_id" = "old"."id"))) THEN
RAISE EXCEPTION USING MESSAGE = E'remove device IO associations before disabling their model', ERRCODE = E'23514';
END IF;
IF EXISTS (SELECT 1 FROM "device_external_io_binding" AS "b" INNER JOIN "device_external_io" AS "s" ON ("s"."device_id" = "b"."device_id") WHERE (("s"."protocol_config_id" = "old"."id") AND (NOT EXISTS (SELECT 1 FROM "jsonb_array_elements"(("new"."config" -> E'points')) AS "point" ("value") WHERE ((CAST(("point"."value" ->> E'id') AS UUID) = "b"."point_id") AND (("point"."value" ->> E'kind') = "b"."kind")))))) THEN
RAISE EXCEPTION USING MESSAGE = E'remove IO bindings before removing or changing their points', ERRCODE = E'23514';
END IF;
RETURN "new";
END$$;

CREATE FUNCTION public.guard_link_external_io_node() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
IF (((("old"."edge_node_id" IS DISTINCT FROM "new"."edge_node_id") OR ("old"."execution" IS DISTINCT FROM "new"."execution")) OR ("new"."deleted_at" IS NOT NULL)) AND EXISTS (SELECT 1 FROM "device_external_io" AS "s" INNER JOIN "device" AS "d" ON ("d"."id" = "s"."device_id") WHERE (("d"."link_id" = "old"."id") AND ("d"."deleted_at" IS NULL)))) THEN
RAISE EXCEPTION USING MESSAGE = E'remove external IO before changing its edge link', ERRCODE = E'23514';
END IF;
RETURN "new";
END$$;

CREATE FUNCTION public.iot_utc_timestamp(value timestamp with time zone) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    AS $$
SELECT to_char(value AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
$$;

COMMENT ON FUNCTION public.iot_utc_timestamp(value timestamp with time zone) IS 'Serializes typed timestamps at the public API boundary as UTC RFC 3339 seconds';

CREATE FUNCTION public.lock_acquisition_configuration() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
PERFORM "pg_advisory_xact_lock"(CAST()sql" + std::to_string(service::message::lock::kAcquisitionConfiguration) + R"sql( AS BIGINT));
RETURN NULL;
END$$;

CREATE FUNCTION public.protect_channel_binding() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF (NEW.protocol,NEW.execution,NEW.edge_node_id,NEW.deleted_at,
      NEW.endpoint->>'transport',NEW.endpoint->>'mode') IS DISTINCT FROM
     (OLD.protocol,OLD.execution,OLD.edge_node_id,OLD.deleted_at,
      OLD.endpoint->>'transport',OLD.endpoint->>'mode')
     AND EXISTS(SELECT 1 FROM device WHERE link_id=OLD.id AND deleted_at IS NULL) THEN
    RAISE EXCEPTION 'Move or remove bound devices before changing channel identity';
  END IF;
  RETURN NEW;
END $$;

CREATE FUNCTION public.publish_dead_letter_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF TG_OP = 'INSERT' THEN
    IF NEW.published_at IS NOT NULL OR NEW.dead_lettered_at IS NULL THEN RETURN NULL; END IF;
  ELSIF TG_OP = 'DELETE' THEN
    IF OLD.published_at IS NOT NULL OR OLD.dead_lettered_at IS NULL THEN RETURN NULL; END IF;
  ELSE
    IF NOT ((OLD.published_at IS NULL AND OLD.dead_lettered_at IS NOT NULL)
         OR (NEW.published_at IS NULL AND NEW.dead_lettered_at IS NOT NULL)) THEN RETURN NULL; END IF;
    IF OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF;
  END IF;
  INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
  VALUES(gen_random_uuid(),'query.changed','system','outbox_event',TG_OP,1);
  RETURN NULL;
END $$;

CREATE FUNCTION public.publish_edge_dtu_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF TG_OP = 'UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF;
  INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
  VALUES(gen_random_uuid(),'query.changed','edge-dtu',COALESCE(NEW.node_id,OLD.node_id)::text,TG_OP,2);
  RETURN NULL;
END $$;

CREATE FUNCTION public.publish_edge_task_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE changed RECORD;
BEGIN
 FOR changed IN SELECT CASE WHEN task_type='io' THEN TG_ARGV[0] ELSE 'edge' END AS topic, string_agg(DISTINCT node_id::text,',') AS ids FROM query_changed_rows GROUP BY 1 LOOP
  INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
   VALUES(gen_random_uuid(),'query.changed',changed.topic,changed.ids,TG_OP,2);
 END LOOP;
 RETURN NULL;
END $$;

CREATE FUNCTION public.publish_query_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE changed BIGINT; identified BIGINT; distinct_ids BIGINT; ids TEXT;
BEGIN
  IF TG_NARGS > 1 THEN
    EXECUTE format('SELECT count(*), count(%I), count(DISTINCT %I), string_agg(DISTINCT %I::text, '','') FROM query_changed_rows',
        TG_ARGV[1], TG_ARGV[1], TG_ARGV[1])
      INTO changed, identified, distinct_ids, ids;
    IF changed = 0 THEN RETURN NULL; END IF;
    -- Rows without an id or too many ids publish the whole topic.
    IF identified < changed OR distinct_ids > 1000 THEN ids := ''; END IF;
  ELSE
    IF NOT EXISTS (SELECT 1 FROM query_changed_rows) THEN RETURN NULL; END IF;
    ids := '';
  END IF;
  INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version)
  VALUES(gen_random_uuid(),'query.changed',TG_ARGV[0],COALESCE(ids,''),TG_OP,2);
  RETURN NULL;
END $$;

CREATE FUNCTION public.refresh_device_external_io() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
DELETE FROM "device_external_io_binding" WHERE ("device_id" IN (SELECT "device_id" FROM "device_external_io" WHERE ("device_id" = "new"."device_id")));
INSERT INTO "device_external_io_binding" ("device_id", "point_id", "node_id", "kind", "channel") SELECT "s"."device_id", CAST(("point"."value" ->> E'id') AS UUID), "s"."node_id", ("point"."value" ->> E'kind'), ("point"."value" ->> E'channel') FROM "device_external_io" AS "s" INNER JOIN "protocol_config" AS "p" ON ("p"."id" = "s"."protocol_config_id") CROSS JOIN LATERAL "jsonb_array_elements"(("p"."config" -> E'points')) AS "point" ("value") WHERE ("s"."device_id" = "new"."device_id");
RETURN "new";
END$$;

CREATE FUNCTION public.refresh_external_io_scheme() RETURNS trigger
    LANGUAGE plpgsql
    AS $$BEGIN
DELETE FROM "device_external_io_binding" WHERE ("device_id" IN (SELECT "device_id" FROM "device_external_io" WHERE ("protocol_config_id" = "new"."id")));
INSERT INTO "device_external_io_binding" ("device_id", "point_id", "node_id", "kind", "channel") SELECT "s"."device_id", CAST(("point"."value" ->> E'id') AS UUID), "s"."node_id", ("point"."value" ->> E'kind'), ("point"."value" ->> E'channel') FROM "device_external_io" AS "s" INNER JOIN "protocol_config" AS "p" ON ("p"."id" = "s"."protocol_config_id") CROSS JOIN LATERAL "jsonb_array_elements"(("p"."config" -> E'points')) AS "point" ("value") WHERE ("s"."protocol_config_id" = "new"."id");
RETURN "new";
END$$;

CREATE FUNCTION public.refresh_mqtt_device_identity() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF NEW.protocol='MQTT' AND NEW.config->>'identityProperty' IS DISTINCT FROM OLD.config->>'identityProperty' THEN
    UPDATE device SET protocol_params=protocol_params WHERE protocol_config_id=NEW.id;
  END IF;
  RETURN NEW;
END $$;

CREATE FUNCTION public.vpn_desktop_user_authorized(subject_id uuid) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
SELECT NOT EXISTS (
  SELECT 1 FROM (VALUES ('iot:vpn:query'), ('iot:vpn:enroll'), ('iot:edge:query')) required(permission)
  WHERE NOT EXISTS (
    SELECT 1 FROM sys_user_role membership
    JOIN sys_user account ON account.id = membership.user_id
    JOIN sys_role role ON role.id = membership.role_id
    WHERE membership.user_id = subject_id
      AND account.status = 'enabled' AND account.deleted_at IS NULL
      AND role.status = 'enabled' AND role.deleted_at IS NULL
      AND (role.code = 'superadmin' OR role.permissions ? '*' OR role.permissions ? required.permission)
  )
);
$$;

CREATE FUNCTION public.vpn_peer_edge_selection_revision() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  UPDATE vpn_peer SET config_revision = config_revision + 1, updated_at = NOW()
  WHERE id = COALESCE(NEW.peer_id, OLD.peer_id);
  IF TG_OP = 'DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END $$;

SET default_tablespace = '';

SET default_table_access_method = heap;

CREATE VIEW public.device_model AS
 SELECT d.id AS device_id,
    p.id,
    p.protocol,
    p.name,
    p.config,
    p.remark,
    p.created_by,
    p.created_at,
    p.updated_at,
    p.enabled,
    p.deleted_at
   FROM (public.device d
     JOIN public.protocol_config p ON ((p.id = d.protocol_config_id)));

CREATE VIEW public.vpn_effective_edge_access AS
 SELECT source.id AS peer_id,
    source.network_id,
    edge_peer.id AS edge_peer_id,
    edge.id AS edge_node_id,
    host(edge_peer.assigned_ipv4) AS edge_address
   FROM (((public.vpn_peer source
     JOIN public.vpn_network network ON ((network.id = source.network_id)))
     JOIN public.vpn_peer edge_peer ON (((edge_peer.network_id = source.network_id) AND ((edge_peer.peer_type)::text = 'edge'::text) AND ((edge_peer.status)::text = 'active'::text))))
     JOIN public.edge_node edge ON (((edge.id = edge_peer.edge_node_id) AND ((edge.enrollment_status)::text = 'approved'::text))))
  WHERE (((source.status)::text = 'active'::text) AND (network.status = 'enabled'::public.status_enum) AND (network.deleted_at IS NULL) AND ((NOT source.client_managed) OR (public.vpn_desktop_user_authorized(source.user_id) AND (EXISTS ( SELECT 1
           FROM public.vpn_peer_edge_selection selection
          WHERE ((selection.peer_id = source.id) AND (selection.edge_node_id = edge.id)))))));

CREATE VIEW public.vpn_effective_route_access AS
 SELECT access.peer_id,
    route.virtual_cidr
   FROM (public.vpn_effective_edge_access access
     JOIN public.vpn_route route ON (((route.edge_peer_id = access.edge_peer_id) AND (route.network_id = access.network_id) AND route.enabled AND ((route.status)::text = 'active'::text))));

ALTER TABLE ONLY public.alert_evaluation_receipt
    ADD CONSTRAINT alert_evaluation_receipt_pkey PRIMARY KEY (message_id);

ALTER TABLE ONLY public.alert_event_outbox
    ADD CONSTRAINT alert_event_outbox_pkey PRIMARY KEY (event_id, event_type);

ALTER TABLE ONLY public.alert_input_state
    ADD CONSTRAINT alert_input_state_pkey PRIMARY KEY (device_id);

ALTER TABLE ONLY public.alert_rule
    ADD CONSTRAINT alert_rule_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.alert_rule_state
    ADD CONSTRAINT alert_rule_state_pkey PRIMARY KEY (rule_id);

ALTER TABLE ONLY public.alert_rule_template
    ADD CONSTRAINT alert_rule_template_pkey PRIMARY KEY (id);

ALTER TABLE public.open_alert_record
    ADD CONSTRAINT ck_open_alert_record_severity CHECK ((severity IN ('critical', 'warning', 'info'))) NOT VALID;

ALTER TABLE public.open_alert_record
    ADD CONSTRAINT ck_open_alert_record_status CHECK ((status IN ('active', 'acknowledged', 'resolved'))) NOT VALID;

ALTER TABLE ONLY public.command_attempt
    ADD CONSTRAINT command_attempt_pkey PRIMARY KEY (operation_id);

ALTER TABLE ONLY public.command_operation
    ADD CONSTRAINT command_operation_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.command_operation
    ADD CONSTRAINT command_operation_request_id_ordinal_key UNIQUE (request_id, ordinal);

ALTER TABLE ONLY public.command_request
    ADD CONSTRAINT command_request_actor_idempotency_key_key UNIQUE (actor, idempotency_key);

ALTER TABLE ONLY public.command_request
    ADD CONSTRAINT command_request_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.data_sync_rule
    ADD CONSTRAINT data_sync_rule_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.data_sync_state
    ADD CONSTRAINT data_sync_state_pkey PRIMARY KEY (rule_id);

ALTER TABLE ONLY public.device_data_ingest_state
    ADD CONSTRAINT device_data_ingest_state_pkey PRIMARY KEY (device_id);

ALTER TABLE ONLY public.device_data_acquisition
    ADD CONSTRAINT device_data_acquisition_pkey PRIMARY KEY (id, report_time);

ALTER TABLE ONLY public.device_data
    ADD CONSTRAINT device_data_pkey PRIMARY KEY (device_id, point_id, report_time, acquisition_id);

ALTER TABLE ONLY public.device_data_storage_state
    ADD CONSTRAINT device_data_storage_state_pkey PRIMARY KEY (device_id, stream);

ALTER TABLE ONLY public.device_external_io_binding
    ADD CONSTRAINT device_external_io_binding_pkey PRIMARY KEY (device_id, point_id);

ALTER TABLE ONLY public.device_external_io_binding
    ADD CONSTRAINT device_external_io_channel_key UNIQUE (device_id, channel);

ALTER TABLE ONLY public.device_external_io
    ADD CONSTRAINT device_external_io_device_node_key UNIQUE (device_id, node_id);

ALTER TABLE ONLY public.device_external_io
    ADD CONSTRAINT device_external_io_pkey PRIMARY KEY (device_id);

ALTER TABLE ONLY public.device_group
    ADD CONSTRAINT device_group_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.device
    ADD CONSTRAINT device_id_link_key UNIQUE (id, link_id);

ALTER TABLE ONLY public.device_latest_value
    ADD CONSTRAINT device_latest_value_pkey PRIMARY KEY (device_id, element_id);

ALTER TABLE ONLY public.device
    ADD CONSTRAINT device_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.edge_acquisition_calculation
    ADD CONSTRAINT edge_acquisition_calculation_pkey PRIMARY KEY (node_id, digest, device_id);

ALTER TABLE ONLY public.edge_acquisition_epoch
    ADD CONSTRAINT edge_acquisition_epoch_pkey PRIMARY KEY (node_id);

ALTER TABLE ONLY public.edge_acquisition_sample
    ADD CONSTRAINT edge_acquisition_sample_pkey PRIMARY KEY (node_id, digest, device_id, record_id);

ALTER TABLE ONLY public.edge_acquisition_snapshot
    ADD CONSTRAINT edge_acquisition_snapshot_pkey PRIMARY KEY (node_id, digest);

ALTER TABLE ONLY public.edge_acquisition_snapshot
    ADD CONSTRAINT edge_acquisition_snapshot_revision_key UNIQUE (node_id, revision);

ALTER TABLE ONLY public.edge_config_revision
    ADD CONSTRAINT edge_config_revision_pkey PRIMARY KEY (node_id, revision);

ALTER TABLE ONLY public.edge_dtu
    ADD CONSTRAINT edge_dtu_pkey PRIMARY KEY (node_id, channel_id);

ALTER TABLE ONLY public.edge_firmware
    ADD CONSTRAINT edge_firmware_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.edge_node_group
    ADD CONSTRAINT edge_node_group_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.edge_node_interface
    ADD CONSTRAINT edge_node_interface_pkey PRIMARY KEY (node_id, name);

ALTER TABLE ONLY public.edge_node_network
    ADD CONSTRAINT edge_node_network_pkey PRIMARY KEY (node_id, name);

ALTER TABLE ONLY public.edge_node
    ADD CONSTRAINT edge_node_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.edge_node_platform
    ADD CONSTRAINT edge_node_platform_pkey PRIMARY KEY (node_id, platform_id);

ALTER TABLE ONLY public.edge_node_serial
    ADD CONSTRAINT edge_node_serial_pkey PRIMARY KEY (node_id, path);

ALTER TABLE ONLY public.edge_task
    ADD CONSTRAINT edge_task_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.gb28181_channel
    ADD CONSTRAINT gb28181_channel_pkey PRIMARY KEY (device_id, id);

ALTER TABLE ONLY public.gb28181_device
    ADD CONSTRAINT gb28181_device_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.gb28181_stream
    ADD CONSTRAINT gb28181_stream_pkey PRIMARY KEY (app, stream, schema);

ALTER TABLE ONLY public.link
    ADD CONSTRAINT link_id_node_key UNIQUE (id, edge_node_id);

ALTER TABLE ONLY public.link
    ADD CONSTRAINT link_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.open_access_key_device
    ADD CONSTRAINT open_access_key_device_pkey PRIMARY KEY (access_key_id, device_id);

ALTER TABLE ONLY public.open_access_key
    ADD CONSTRAINT open_access_key_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.open_access_log
    ADD CONSTRAINT open_access_log_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.open_alert_record
    ADD CONSTRAINT open_alert_record_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.open_mqtt
    ADD CONSTRAINT open_mqtt_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.open_webhook
    ADD CONSTRAINT open_webhook_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.outbox_consumer_receipt
    ADD CONSTRAINT outbox_consumer_receipt_pkey PRIMARY KEY (consumer_name, event_id);

ALTER TABLE ONLY public.outbox_event
    ADD CONSTRAINT outbox_event_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.protocol_config
    ADD CONSTRAINT protocol_config_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.security_audit_log
    ADD CONSTRAINT security_audit_log_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sys_auth_session
    ADD CONSTRAINT sys_auth_session_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sys_department
    ADD CONSTRAINT sys_department_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sys_resource_grant
    ADD CONSTRAINT sys_resource_grant_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sys_resource_grant
    ADD CONSTRAINT sys_resource_grant_subject_resource_unique UNIQUE (subject_type, subject_id, resource_type, resource_id);

ALTER TABLE ONLY public.sys_role
    ADD CONSTRAINT sys_role_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sys_user
    ADD CONSTRAINT sys_user_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sys_user_role
    ADD CONSTRAINT sys_user_role_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sys_user_role
    ADD CONSTRAINT sys_user_role_user_id_role_id_key UNIQUE (user_id, role_id);

ALTER TABLE ONLY public.vpn_network
    ADD CONSTRAINT vpn_network_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.vpn_peer_edge_selection
    ADD CONSTRAINT vpn_peer_edge_selection_pkey PRIMARY KEY (peer_id, edge_node_id);

ALTER TABLE ONLY public.vpn_peer
    ADD CONSTRAINT vpn_peer_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.vpn_route
    ADD CONSTRAINT vpn_route_edge_peer_id_target_cidr_key UNIQUE (edge_peer_id, target_cidr);

ALTER TABLE ONLY public.vpn_route
    ADD CONSTRAINT vpn_route_network_id_virtual_cidr_key UNIQUE (network_id, virtual_cidr);

ALTER TABLE ONLY public.vpn_route
    ADD CONSTRAINT vpn_route_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.alert_input_state
    ADD CONSTRAINT alert_input_state_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id);

ALTER TABLE ONLY public.alert_rule
    ADD CONSTRAINT alert_rule_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.alert_rule
    ADD CONSTRAINT alert_rule_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.alert_rule_state
    ADD CONSTRAINT alert_rule_state_rule_id_fkey FOREIGN KEY (rule_id) REFERENCES public.alert_rule(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.alert_rule_template
    ADD CONSTRAINT alert_rule_template_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.alert_rule_template
    ADD CONSTRAINT alert_rule_template_protocol_config_id_fkey FOREIGN KEY (protocol_config_id) REFERENCES public.protocol_config(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.command_attempt
    ADD CONSTRAINT command_attempt_operation_id_fkey FOREIGN KEY (operation_id) REFERENCES public.command_operation(id);

ALTER TABLE ONLY public.command_operation
    ADD CONSTRAINT command_operation_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id);

ALTER TABLE ONLY public.command_operation
    ADD CONSTRAINT command_operation_request_id_fkey FOREIGN KEY (request_id) REFERENCES public.command_request(id);

ALTER TABLE ONLY public.command_request
    ADD CONSTRAINT command_request_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id);

ALTER TABLE ONLY public.data_sync_rule
    ADD CONSTRAINT data_sync_rule_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.data_sync_rule
    ADD CONSTRAINT data_sync_rule_source_device_id_fkey FOREIGN KEY (source_device_id) REFERENCES public.device(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.data_sync_rule
    ADD CONSTRAINT data_sync_rule_target_device_id_fkey FOREIGN KEY (target_device_id) REFERENCES public.device(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.data_sync_state
    ADD CONSTRAINT data_sync_state_rule_id_fkey FOREIGN KEY (rule_id) REFERENCES public.data_sync_rule(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.device
    ADD CONSTRAINT device_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device_data_acquisition
    ADD CONSTRAINT device_data_acquisition_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device_data_acquisition
    ADD CONSTRAINT device_data_acquisition_link_id_fkey FOREIGN KEY (link_id) REFERENCES public.link(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device_data
    ADD CONSTRAINT device_data_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device_data_ingest_state
    ADD CONSTRAINT device_data_ingest_state_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.device_data
    ADD CONSTRAINT device_data_link_id_fkey FOREIGN KEY (link_id) REFERENCES public.link(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device_data_storage_state
    ADD CONSTRAINT device_data_storage_state_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.device_external_io_binding
    ADD CONSTRAINT device_external_io_binding_device_node_fkey FOREIGN KEY (device_id, node_id) REFERENCES public.device_external_io(device_id, node_id) ON DELETE CASCADE;

ALTER TABLE ONLY public.device_external_io_binding
    ADD CONSTRAINT device_external_io_binding_node_fkey FOREIGN KEY (node_id) REFERENCES public.edge_node(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device_external_io
    ADD CONSTRAINT device_external_io_device_link_fkey FOREIGN KEY (device_id, link_id) REFERENCES public.device(id, link_id) ON UPDATE CASCADE ON DELETE CASCADE;

ALTER TABLE ONLY public.device_external_io
    ADD CONSTRAINT device_external_io_link_node_fkey FOREIGN KEY (link_id, node_id) REFERENCES public.link(id, edge_node_id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device_external_io
    ADD CONSTRAINT device_external_io_protocol_fkey FOREIGN KEY (protocol_config_id) REFERENCES public.protocol_config(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device_group
    ADD CONSTRAINT device_group_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device
    ADD CONSTRAINT device_group_id_fkey FOREIGN KEY (group_id) REFERENCES public.device_group(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device_group
    ADD CONSTRAINT device_group_parent_id_fkey FOREIGN KEY (parent_id) REFERENCES public.device_group(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device_latest_value
    ADD CONSTRAINT device_latest_value_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.device
    ADD CONSTRAINT device_link_id_fkey FOREIGN KEY (link_id) REFERENCES public.link(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.device
    ADD CONSTRAINT device_protocol_config_id_fkey FOREIGN KEY (protocol_config_id) REFERENCES public.protocol_config(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.edge_acquisition_calculation
    ADD CONSTRAINT edge_acquisition_calculation_snapshot_fkey FOREIGN KEY (node_id, digest) REFERENCES public.edge_acquisition_snapshot(node_id, digest) ON DELETE CASCADE;

ALTER TABLE ONLY public.edge_acquisition_epoch
    ADD CONSTRAINT edge_acquisition_epoch_node_fkey FOREIGN KEY (node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.edge_acquisition_sample
    ADD CONSTRAINT edge_acquisition_sample_snapshot_fkey FOREIGN KEY (node_id, digest) REFERENCES public.edge_acquisition_snapshot(node_id, digest) ON DELETE CASCADE;

ALTER TABLE ONLY public.edge_acquisition_snapshot
    ADD CONSTRAINT edge_acquisition_snapshot_node_fkey FOREIGN KEY (node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.edge_config_revision
    ADD CONSTRAINT edge_config_revision_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.edge_config_revision
    ADD CONSTRAINT edge_config_revision_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.edge_dtu
    ADD CONSTRAINT edge_dtu_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.edge_firmware
    ADD CONSTRAINT edge_firmware_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.edge_node
    ADD CONSTRAINT edge_node_approved_by_fkey FOREIGN KEY (approved_by) REFERENCES public.sys_user(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.edge_node_group
    ADD CONSTRAINT edge_node_group_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.edge_node
    ADD CONSTRAINT edge_node_group_id_fkey FOREIGN KEY (group_id) REFERENCES public.edge_node_group(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.edge_node_group
    ADD CONSTRAINT edge_node_group_parent_id_fkey FOREIGN KEY (parent_id) REFERENCES public.edge_node_group(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.edge_node_interface
    ADD CONSTRAINT edge_node_interface_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.edge_node_network
    ADD CONSTRAINT edge_node_network_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.edge_node_platform
    ADD CONSTRAINT edge_node_platform_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.edge_node_serial
    ADD CONSTRAINT edge_node_serial_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.edge_task
    ADD CONSTRAINT edge_task_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.edge_task
    ADD CONSTRAINT edge_task_node_id_fkey FOREIGN KEY (node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.link
    ADD CONSTRAINT fk_link_edge_node FOREIGN KEY (edge_node_id) REFERENCES public.edge_node(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.open_alert_record
    ADD CONSTRAINT fk_open_alert_record_rule FOREIGN KEY (rule_id) REFERENCES public.alert_rule(id) ON DELETE SET NULL NOT VALID;

ALTER TABLE ONLY public.sys_department
    ADD CONSTRAINT fk_sys_department_leader FOREIGN KEY (leader_id) REFERENCES public.sys_user(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.gb28181_channel
    ADD CONSTRAINT gb28181_channel_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.gb28181_device(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.gb28181_device
    ADD CONSTRAINT gb28181_device_mapped_device_id_fkey FOREIGN KEY (mapped_device_id) REFERENCES public.device(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.link
    ADD CONSTRAINT link_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.open_access_key
    ADD CONSTRAINT open_access_key_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.open_access_key_device
    ADD CONSTRAINT open_access_key_device_access_key_id_fkey FOREIGN KEY (access_key_id) REFERENCES public.open_access_key(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.open_access_key_device
    ADD CONSTRAINT open_access_key_device_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.open_access_log
    ADD CONSTRAINT open_access_log_access_key_id_fkey FOREIGN KEY (access_key_id) REFERENCES public.open_access_key(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.open_access_log
    ADD CONSTRAINT open_access_log_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.open_access_log
    ADD CONSTRAINT open_access_log_mqtt_fkey FOREIGN KEY (mqtt_id) REFERENCES public.open_mqtt(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.open_access_log
    ADD CONSTRAINT open_access_log_webhook_id_fkey FOREIGN KEY (webhook_id) REFERENCES public.open_webhook(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.open_alert_record
    ADD CONSTRAINT open_alert_record_acknowledged_by_fkey FOREIGN KEY (acknowledged_by) REFERENCES public.sys_user(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.open_alert_record
    ADD CONSTRAINT open_alert_record_device_id_fkey FOREIGN KEY (device_id) REFERENCES public.device(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.open_mqtt
    ADD CONSTRAINT open_mqtt_access_key_fkey FOREIGN KEY (access_key_id) REFERENCES public.open_access_key(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.open_webhook
    ADD CONSTRAINT open_webhook_access_key_id_fkey FOREIGN KEY (access_key_id) REFERENCES public.open_access_key(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.protocol_config
    ADD CONSTRAINT protocol_config_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.security_audit_log
    ADD CONSTRAINT security_audit_log_actor_user_id_fkey FOREIGN KEY (actor_user_id) REFERENCES public.sys_user(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.sys_auth_session
    ADD CONSTRAINT sys_auth_session_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.sys_user(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.sys_department
    ADD CONSTRAINT sys_department_parent_id_fkey FOREIGN KEY (parent_id) REFERENCES public.sys_department(id) ON DELETE RESTRICT;

ALTER TABLE ONLY public.sys_resource_grant
    ADD CONSTRAINT sys_resource_grant_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.sys_user
    ADD CONSTRAINT sys_user_department_id_fkey FOREIGN KEY (department_id) REFERENCES public.sys_department(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.sys_user_role
    ADD CONSTRAINT sys_user_role_role_id_fkey FOREIGN KEY (role_id) REFERENCES public.sys_role(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.sys_user_role
    ADD CONSTRAINT sys_user_role_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.sys_user(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.vpn_network
    ADD CONSTRAINT vpn_network_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.vpn_peer
    ADD CONSTRAINT vpn_peer_edge_node_id_fkey FOREIGN KEY (edge_node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.vpn_peer_edge_selection
    ADD CONSTRAINT vpn_peer_edge_selection_edge_node_id_fkey FOREIGN KEY (edge_node_id) REFERENCES public.edge_node(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.vpn_peer_edge_selection
    ADD CONSTRAINT vpn_peer_edge_selection_peer_id_fkey FOREIGN KEY (peer_id) REFERENCES public.vpn_peer(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.vpn_peer
    ADD CONSTRAINT vpn_peer_network_id_fkey FOREIGN KEY (network_id) REFERENCES public.vpn_network(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.vpn_peer
    ADD CONSTRAINT vpn_peer_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.sys_user(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.vpn_route
    ADD CONSTRAINT vpn_route_created_by_fkey FOREIGN KEY (created_by) REFERENCES public.sys_user(id) ON DELETE SET NULL;

ALTER TABLE ONLY public.vpn_route
    ADD CONSTRAINT vpn_route_edge_peer_id_fkey FOREIGN KEY (edge_peer_id) REFERENCES public.vpn_peer(id) ON DELETE CASCADE;

ALTER TABLE ONLY public.vpn_route
    ADD CONSTRAINT vpn_route_network_id_fkey FOREIGN KEY (network_id) REFERENCES public.vpn_network(id) ON DELETE CASCADE;

CREATE UNIQUE INDEX channel_edge_serial_unique ON public.link USING btree (edge_node_id, ((endpoint ->> 'interface'::text))) WHERE ((deleted_at IS NULL) AND ((execution)::text = 'edge'::text) AND ((endpoint ->> 'transport'::text) = 'serial'::text));

CREATE UNIQUE INDEX channel_edge_tcp_unique ON public.link USING btree (edge_node_id, ((endpoint ->> 'interface'::text)), ((endpoint ->> 'mode'::text)), ((endpoint ->> 'ip'::text)), (((endpoint ->> 'port'::text))::integer)) WHERE ((deleted_at IS NULL) AND ((execution)::text = 'edge'::text) AND ((endpoint ->> 'transport'::text) = 'tcp'::text));

CREATE UNIQUE INDEX device_channel_address_unique ON public.device USING btree (link_id, protocol_address) WHERE (deleted_at IS NULL);

CREATE INDEX device_data_acquisition_report_time_idx ON public.device_data_acquisition USING btree (report_time DESC);

CREATE INDEX device_data_report_time_idx ON public.device_data USING btree (report_time DESC);

CREATE UNIQUE INDEX device_external_io_output_owner ON public.device_external_io_binding USING btree (node_id, channel) WHERE ((kind)::text = 'DO'::text);

CREATE INDEX edge_acquisition_sample_timeline ON public.edge_acquisition_sample USING btree (node_id, digest, device_id, observed_at_ms, record_id);

CREATE UNIQUE INDEX edge_io_pending_channel ON public.edge_task USING btree (node_id, ((request ->> 'channel'::text))) WHERE (((task_type)::text = 'io'::text) AND (status NOT IN ('succeeded', 'failed')));

CREATE INDEX edge_io_pending_deadline ON public.edge_task USING btree ((((request ->> 'startBeforeMs'::text))::bigint)) WHERE (((task_type)::text = 'io'::text) AND ((status)::text = 'pending'::text));

CREATE INDEX idx_alert_evaluation_receipt_created ON public.alert_evaluation_receipt USING btree (created_at);

CREATE INDEX idx_alert_event_outbox_created ON public.alert_event_outbox USING btree (created_at, event_id);

CREATE INDEX idx_alert_rule_device ON public.alert_rule USING btree (device_id) WHERE (deleted_at IS NULL);

CREATE INDEX idx_alert_rule_enabled_device ON public.alert_rule USING btree (device_id) WHERE ((deleted_at IS NULL) AND (status = 'enabled'::public.status_enum));

CREATE UNIQUE INDEX idx_alert_rule_name_device_active ON public.alert_rule USING btree (device_id, name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_alert_rule_status ON public.alert_rule USING btree (status) WHERE (deleted_at IS NULL);

CREATE INDEX idx_alert_template_category ON public.alert_rule_template USING btree (category) WHERE (deleted_at IS NULL);

CREATE UNIQUE INDEX idx_alert_template_name_active ON public.alert_rule_template USING btree (name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_command_attempt_pending ON public.command_attempt USING btree (deadline) WHERE (claimed_at IS NULL);

CREATE INDEX idx_command_operation_device ON public.command_operation USING btree (device_id, created_at DESC);

CREATE INDEX idx_data_sync_rule_enabled_source ON public.data_sync_rule USING btree (source_device_id) WHERE ((deleted_at IS NULL) AND (status = 'enabled'::public.status_enum));

CREATE UNIQUE INDEX idx_data_sync_rule_name_active ON public.data_sync_rule USING btree (name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_device_created_by_active ON public.device USING btree (created_by, id) WHERE (deleted_at IS NULL);

CREATE INDEX idx_device_data_acquisition ON public.device_data USING btree (acquisition_id, report_time DESC);

CREATE INDEX idx_device_data_acquisition_device_time ON public.device_data_acquisition USING btree (device_id, report_time DESC, id DESC);

CREATE INDEX idx_device_data_acquisition_history ON public.device_data_acquisition USING btree (device_id, function_code, report_time DESC);

CREATE INDEX idx_device_data_acquisition_link_time ON public.device_data_acquisition USING btree (link_id, report_time DESC);

CREATE INDEX idx_device_data_device_time ON public.device_data USING btree (device_id, report_time DESC, acquisition_id DESC);

CREATE INDEX idx_device_data_link_time ON public.device_data USING btree (link_id, report_time DESC);

CREATE INDEX idx_device_deleted ON public.device USING btree (deleted_at);

CREATE INDEX idx_device_group ON public.device USING btree (group_id) WHERE (deleted_at IS NULL);

CREATE INDEX idx_device_group_deleted ON public.device_group USING btree (deleted_at);

CREATE UNIQUE INDEX idx_device_group_name ON public.device_group USING btree (name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_device_group_parent ON public.device_group USING btree (parent_id);

CREATE INDEX idx_device_link ON public.device USING btree (link_id);

CREATE UNIQUE INDEX idx_device_link_code_active ON public.device USING btree (link_id, ((protocol_params ->> 'device_code'::text))) WHERE ((deleted_at IS NULL) AND (COALESCE((protocol_params ->> 'device_code'::text), ''::text) <> ''::text));

CREATE UNIQUE INDEX idx_device_name ON public.device USING btree (name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_device_protocol ON public.device USING btree (protocol_config_id);

CREATE INDEX idx_edge_config_revision_created ON public.edge_config_revision USING btree (node_id, created_at DESC);

CREATE INDEX idx_edge_firmware_created ON public.edge_firmware USING btree (created_at DESC);

CREATE INDEX idx_edge_node_capability_gin ON public.edge_node USING gin (capability);

CREATE INDEX idx_edge_node_group_id ON public.edge_node USING btree (group_id);

CREATE UNIQUE INDEX idx_edge_node_group_name_active ON public.edge_node_group USING btree (name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_edge_node_group_parent ON public.edge_node_group USING btree (parent_id, sort_order) WHERE (deleted_at IS NULL);

CREATE UNIQUE INDEX idx_edge_node_platform_imei ON public.edge_node USING btree (platform_id, imei);

CREATE INDEX idx_edge_node_sort_order ON public.edge_node USING btree (sort_order, created_at DESC, id);

CREATE INDEX idx_edge_node_status_seen ON public.edge_node USING btree (enrollment_status, last_seen_at DESC);

CREATE INDEX idx_edge_task_node_created ON public.edge_task USING btree (node_id, created_at DESC);

CREATE INDEX idx_gb28181_channel_online ON public.gb28181_channel USING btree (device_id, online);

CREATE INDEX idx_gb28181_device_mapped ON public.gb28181_device USING btree (mapped_device_id) WHERE (mapped_device_id IS NOT NULL);

CREATE INDEX idx_gb28181_device_online ON public.gb28181_device USING btree (online, last_seen_at DESC);

CREATE INDEX idx_gb28181_stream_online ON public.gb28181_stream USING btree (online, updated_at DESC);

CREATE INDEX idx_link_deleted ON public.link USING btree (deleted_at);

CREATE INDEX idx_link_edge_node ON public.link USING btree (edge_node_id) WHERE (((execution)::text = 'edge'::text) AND (deleted_at IS NULL));

CREATE INDEX idx_link_endpoint_gin ON public.link USING gin (endpoint);

CREATE INDEX idx_link_endpoint_mode ON public.link USING btree (((endpoint ->> 'mode'::text))) WHERE (deleted_at IS NULL);

CREATE INDEX idx_link_execution ON public.link USING btree (execution) WHERE (deleted_at IS NULL);

CREATE UNIQUE INDEX idx_link_name ON public.link USING btree (name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_link_protocol ON public.link USING btree (protocol);

CREATE INDEX idx_link_status_active ON public.link USING btree (status) WHERE (deleted_at IS NULL);

CREATE INDEX idx_open_access_key_active ON public.open_access_key USING btree (status, expires_at) WHERE (deleted_at IS NULL);

CREATE INDEX idx_open_access_key_device_device ON public.open_access_key_device USING btree (device_id);

CREATE UNIQUE INDEX idx_open_access_key_hash ON public.open_access_key USING btree (access_key_hash);

CREATE UNIQUE INDEX idx_open_access_key_name_active ON public.open_access_key USING btree (name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_open_access_log_device_time ON public.open_access_log USING btree (device_id, created_at DESC);

CREATE INDEX idx_open_access_log_key_time ON public.open_access_log USING btree (access_key_id, created_at DESC);

CREATE INDEX idx_open_access_log_time ON public.open_access_log USING btree (created_at DESC, id DESC);

CREATE INDEX idx_open_access_log_webhook_time ON public.open_access_log USING btree (webhook_id, created_at DESC);

CREATE INDEX idx_open_alert_device_time ON public.open_alert_record USING btree (device_id, triggered_at DESC);

CREATE UNIQUE INDEX idx_open_alert_one_unresolved_rule ON public.open_alert_record USING btree (rule_id) WHERE ((rule_id IS NOT NULL) AND (status IN ('active', 'acknowledged')));

CREATE INDEX idx_open_alert_resolved_time ON public.open_alert_record USING btree (resolved_at DESC) WHERE ((status)::text = 'resolved'::text);

CREATE INDEX idx_open_alert_rule_time ON public.open_alert_record USING btree (rule_id, triggered_at DESC);

CREATE INDEX idx_open_alert_status_time ON public.open_alert_record USING btree (status, triggered_at DESC);

CREATE INDEX idx_open_alert_time ON public.open_alert_record USING btree (triggered_at DESC, id DESC);

CREATE INDEX idx_open_alert_unresolved_summary ON public.open_alert_record USING btree (severity, device_id) WHERE (status IN ('active', 'acknowledged'));

CREATE UNIQUE INDEX idx_open_mqtt_name_active ON public.open_mqtt USING btree (access_key_id, name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_open_webhook_active ON public.open_webhook USING btree (access_key_id, status) WHERE (deleted_at IS NULL);

CREATE UNIQUE INDEX idx_open_webhook_name_active ON public.open_webhook USING btree (access_key_id, name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_outbox_consumer_receipt_processed_at ON public.outbox_consumer_receipt USING btree (processed_at);

CREATE INDEX idx_outbox_event_pending ON public.outbox_event USING btree (available_at, occurred_at, id) WHERE ((published_at IS NULL) AND (dead_lettered_at IS NULL));

CREATE INDEX idx_protocol_config_deleted ON public.protocol_config USING btree (deleted_at);

CREATE UNIQUE INDEX idx_protocol_config_name ON public.protocol_config USING btree (name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_protocol_config_protocol ON public.protocol_config USING btree (protocol);

CREATE INDEX idx_security_audit_actor_time ON public.security_audit_log USING btree (actor_user_id, occurred_at DESC);

CREATE INDEX idx_security_audit_resource_time ON public.security_audit_log USING btree (resource_type, resource_id, occurred_at DESC);

CREATE INDEX idx_sys_auth_session_expires ON public.sys_auth_session USING btree (expires_at) WHERE (revoked_at IS NULL);

CREATE INDEX idx_sys_auth_session_user ON public.sys_auth_session USING btree (user_id);

CREATE UNIQUE INDEX idx_sys_department_code ON public.sys_department USING btree (code) WHERE ((code IS NOT NULL) AND (deleted_at IS NULL));

CREATE INDEX idx_sys_department_deleted ON public.sys_department USING btree (deleted_at);

CREATE INDEX idx_sys_department_parent ON public.sys_department USING btree (parent_id);

CREATE INDEX idx_sys_department_path ON public.sys_department USING btree (materialized_path text_pattern_ops) WHERE (deleted_at IS NULL);

CREATE INDEX idx_sys_resource_grant_resource ON public.sys_resource_grant USING btree (resource_type, resource_id);

CREATE INDEX idx_sys_resource_grant_subject ON public.sys_resource_grant USING btree (subject_type, subject_id, resource_type);

CREATE UNIQUE INDEX idx_sys_role_code_active ON public.sys_role USING btree (code) WHERE (deleted_at IS NULL);

CREATE INDEX idx_sys_role_deleted ON public.sys_role USING btree (deleted_at);

CREATE INDEX idx_sys_role_status_deleted ON public.sys_role USING btree (status, deleted_at);

CREATE INDEX idx_sys_user_deleted ON public.sys_user USING btree (deleted_at);

CREATE INDEX idx_sys_user_department ON public.sys_user USING btree (department_id) WHERE (deleted_at IS NULL);

CREATE INDEX idx_sys_user_role_role ON public.sys_user_role USING btree (role_id);

CREATE INDEX idx_sys_user_role_user ON public.sys_user_role USING btree (user_id);

CREATE UNIQUE INDEX idx_sys_user_username_active ON public.sys_user USING btree (username) WHERE (deleted_at IS NULL);

CREATE UNIQUE INDEX idx_vpn_network_name_active ON public.vpn_network USING btree (name) WHERE (deleted_at IS NULL);

CREATE INDEX idx_vpn_network_status_active ON public.vpn_network USING btree (status) WHERE (deleted_at IS NULL);

CREATE INDEX idx_vpn_peer_edge ON public.vpn_peer USING btree (edge_node_id) WHERE (edge_node_id IS NOT NULL);

CREATE INDEX idx_vpn_peer_edge_selection_edge ON public.vpn_peer_edge_selection USING btree (edge_node_id);

CREATE UNIQUE INDEX idx_vpn_peer_network_ip ON public.vpn_peer USING btree (network_id, assigned_ipv4) WHERE (((peer_type)::text <> 'windows'::text) OR ((status)::text <> 'revoked'::text));

CREATE INDEX idx_vpn_peer_network_status ON public.vpn_peer USING btree (network_id, status);

CREATE UNIQUE INDEX idx_vpn_peer_public_key ON public.vpn_peer USING btree (public_key) WHERE ((public_key)::text <> ''::text);

CREATE INDEX idx_vpn_peer_user ON public.vpn_peer USING btree (user_id) WHERE (user_id IS NOT NULL);

CREATE INDEX idx_vpn_route_edge_peer ON public.vpn_route USING btree (edge_peer_id, enabled);

CREATE INDEX idx_vpn_route_network ON public.vpn_route USING btree (network_id, enabled);

PERFORM public.create_hypertable('public.device_data_acquisition', 'report_time', chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
ALTER TABLE public.device_data_acquisition SET (timescaledb.compress = TRUE, timescaledb.compress_segmentby = 'device_id', timescaledb.compress_orderby = 'report_time DESC, id DESC');

PERFORM public.create_hypertable('public.device_data', 'report_time', chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
ALTER TABLE public.device_data SET (timescaledb.compress = TRUE, timescaledb.compress_segmentby = 'device_id, point_id', timescaledb.compress_orderby = 'report_time DESC, acquisition_id DESC');

INSERT INTO public.sys_role (id, name, code, description, status, sort_order, permissions)
VALUES ('00000000-0000-7000-8000-000000000001', '超级管理员', 'superadmin', '系统内置角色', 'enabled', 0, '["*"]')
ON CONFLICT (id) DO NOTHING;

INSERT INTO public.vpn_network (id, name, overlay_cidr, hub_public_key, hub_private_key, hub_endpoint, hub_listen_port, status, created_by)
VALUES (
    '00000000-0000-7000-8000-000000000004',
    'iot-server',
    '100.96.0.0/16',
    '',
    '',
    '',
    51820,
    'enabled',
    NULL
)
ON CONFLICT (id) DO NOTHING;

CREATE TRIGGER advance_acquisition_epoch_device AFTER INSERT OR DELETE OR UPDATE OF name, link_id, protocol_config_id, protocol_params, protocol_address, status, deleted_at ON public.device FOR EACH ROW EXECUTE FUNCTION public.advance_acquisition_epoch_device();

CREATE TRIGGER advance_acquisition_epoch_device_external_io AFTER INSERT OR DELETE OR UPDATE OF device_id, link_id, node_id, protocol_config_id, derived_config ON public.device_external_io FOR EACH ROW EXECUTE FUNCTION public.advance_acquisition_epoch_device_external_io();

CREATE TRIGGER advance_acquisition_epoch_device_external_io_binding AFTER INSERT OR DELETE OR UPDATE OF device_id, point_id, node_id, kind, channel ON public.device_external_io_binding FOR EACH ROW EXECUTE FUNCTION public.advance_acquisition_epoch_device_external_io_binding();

CREATE TRIGGER advance_acquisition_epoch_edge_dtu AFTER INSERT OR DELETE OR UPDATE OF node_id, channel_id, config, wire_hex ON public.edge_dtu FOR EACH ROW EXECUTE FUNCTION public.advance_acquisition_epoch_edge_dtu();

CREATE TRIGGER advance_acquisition_epoch_link AFTER INSERT OR DELETE OR UPDATE OF name, protocol, endpoint, execution, edge_node_id, status, debug_enabled, deleted_at ON public.link FOR EACH ROW EXECUTE FUNCTION public.advance_acquisition_epoch_link();

CREATE TRIGGER advance_acquisition_epoch_protocol_config AFTER INSERT OR DELETE OR UPDATE OF protocol, name, config, enabled, deleted_at ON public.protocol_config FOR EACH ROW EXECUTE FUNCTION public.advance_acquisition_epoch_protocol_config();

CREATE TRIGGER channel_binding_guard BEFORE UPDATE ON public.link FOR EACH ROW EXECUTE FUNCTION public.protect_channel_binding();

CREATE TRIGGER device_channel_binding BEFORE INSERT OR UPDATE ON public.device FOR EACH ROW EXECUTE FUNCTION public.bind_device_channel();

CREATE TRIGGER edge_io_binding_delete AFTER DELETE ON public.device_external_io_binding REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change(')sql" + std::string(service::message::live::topic::kEdgeIo) + R"sql(', 'node_id');

CREATE TRIGGER edge_io_binding_insert AFTER INSERT ON public.device_external_io_binding REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change(')sql" + std::string(service::message::live::topic::kEdgeIo) + R"sql(', 'node_id');

CREATE TRIGGER edge_io_binding_update AFTER UPDATE ON public.device_external_io_binding REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change(')sql" + std::string(service::message::live::topic::kEdgeIo) + R"sql(', 'node_id');

CREATE TRIGGER edge_task_io_delete AFTER DELETE ON public.edge_task REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_edge_task_change(')sql" + std::string(service::message::live::topic::kEdgeIo) + R"sql(');

CREATE TRIGGER edge_task_io_insert AFTER INSERT ON public.edge_task REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_edge_task_change(')sql" + std::string(service::message::live::topic::kEdgeIo) + R"sql(');

CREATE TRIGGER edge_task_io_update AFTER UPDATE ON public.edge_task REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_edge_task_change(')sql" + std::string(service::message::live::topic::kEdgeIo) + R"sql(');

CREATE TRIGGER guard_device_external_io BEFORE INSERT OR UPDATE ON public.device_external_io FOR EACH ROW EXECUTE FUNCTION public.guard_device_external_io();

CREATE TRIGGER guard_device_external_io_binding BEFORE INSERT OR UPDATE ON public.device_external_io_binding FOR EACH ROW EXECUTE FUNCTION public.guard_device_external_io_binding();

CREATE TRIGGER guard_device_external_io_node BEFORE UPDATE OF link_id, deleted_at ON public.device FOR EACH ROW EXECUTE FUNCTION public.guard_device_external_io_node();

CREATE TRIGGER guard_external_io_protocol BEFORE UPDATE OF protocol, config, enabled, deleted_at ON public.protocol_config FOR EACH ROW EXECUTE FUNCTION public.guard_external_io_protocol();

CREATE TRIGGER guard_io_binding_control BEFORE INSERT OR UPDATE ON public.device_external_io_binding FOR EACH ROW EXECUTE FUNCTION public.guard_edge_io_control_ownership();

CREATE TRIGGER guard_link_external_io_node BEFORE UPDATE OF edge_node_id, execution, deleted_at ON public.link FOR EACH ROW EXECUTE FUNCTION public.guard_link_external_io_node();

CREATE TRIGGER guard_node_io_control BEFORE INSERT ON public.edge_task FOR EACH ROW WHEN (((new.task_type)::text = 'io'::text)) EXECUTE FUNCTION public.guard_edge_io_control_ownership();

CREATE TRIGGER live_alert_rule_delete AFTER DELETE ON public.alert_rule REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('alert-rule', 'id');

CREATE TRIGGER live_alert_rule_insert AFTER INSERT ON public.alert_rule REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('alert-rule', 'id');

CREATE TRIGGER live_alert_rule_template_delete AFTER DELETE ON public.alert_rule_template REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('alert-rule');

CREATE TRIGGER live_alert_rule_template_insert AFTER INSERT ON public.alert_rule_template REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('alert-rule');

CREATE TRIGGER live_alert_rule_template_update AFTER UPDATE ON public.alert_rule_template REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('alert-rule');

CREATE TRIGGER live_alert_rule_update AFTER UPDATE ON public.alert_rule REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('alert-rule', 'id');

CREATE TRIGGER live_command_operation_delete AFTER DELETE ON public.command_operation REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('command', 'id');

CREATE TRIGGER live_command_operation_insert AFTER INSERT ON public.command_operation REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('command', 'id');

CREATE TRIGGER live_command_operation_update AFTER UPDATE ON public.command_operation REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('command', 'id');

CREATE TRIGGER live_dead_letters AFTER INSERT OR DELETE OR UPDATE ON public.outbox_event FOR EACH ROW EXECUTE FUNCTION public.publish_dead_letter_change();

CREATE TRIGGER live_device_delete AFTER DELETE ON public.device REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('device', 'id');

CREATE TRIGGER live_device_group_delete AFTER DELETE ON public.device_group REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('device-group', 'id');

CREATE TRIGGER live_device_group_insert AFTER INSERT ON public.device_group REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('device-group', 'id');

CREATE TRIGGER live_device_group_update AFTER UPDATE ON public.device_group REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('device-group', 'id');

CREATE TRIGGER live_device_insert AFTER INSERT ON public.device REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('device', 'id');

CREATE TRIGGER live_device_update AFTER UPDATE ON public.device REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('device', 'id');

CREATE TRIGGER live_edge_config_revision_delete AFTER DELETE ON public.edge_config_revision REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_config_revision_insert AFTER INSERT ON public.edge_config_revision REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_config_revision_update AFTER UPDATE ON public.edge_config_revision REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_dtu AFTER INSERT OR DELETE OR UPDATE ON public.edge_dtu FOR EACH ROW EXECUTE FUNCTION public.publish_edge_dtu_change();

CREATE TRIGGER live_edge_firmware_delete AFTER DELETE ON public.edge_firmware REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge');

CREATE TRIGGER live_edge_firmware_insert AFTER INSERT ON public.edge_firmware REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge');

CREATE TRIGGER live_edge_firmware_update AFTER UPDATE ON public.edge_firmware REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge');

CREATE TRIGGER live_edge_node_delete AFTER DELETE ON public.edge_node REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'id');

CREATE TRIGGER live_edge_node_group_delete AFTER DELETE ON public.edge_node_group REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge-group', 'id');

CREATE TRIGGER live_edge_node_group_insert AFTER INSERT ON public.edge_node_group REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge-group', 'id');

CREATE TRIGGER live_edge_node_group_update AFTER UPDATE ON public.edge_node_group REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge-group', 'id');

CREATE TRIGGER live_edge_node_insert AFTER INSERT ON public.edge_node REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'id');

CREATE TRIGGER live_edge_node_interface_delete AFTER DELETE ON public.edge_node_interface REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_interface_insert AFTER INSERT ON public.edge_node_interface REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_interface_update AFTER UPDATE ON public.edge_node_interface REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_network_delete AFTER DELETE ON public.edge_node_network REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_network_insert AFTER INSERT ON public.edge_node_network REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_network_update AFTER UPDATE ON public.edge_node_network REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_platform_delete AFTER DELETE ON public.edge_node_platform REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_platform_insert AFTER INSERT ON public.edge_node_platform REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_platform_update AFTER UPDATE ON public.edge_node_platform REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_serial_delete AFTER DELETE ON public.edge_node_serial REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_serial_insert AFTER INSERT ON public.edge_node_serial REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_serial_update AFTER UPDATE ON public.edge_node_serial REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

CREATE TRIGGER live_edge_node_update AFTER UPDATE ON public.edge_node REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('edge', 'id');

CREATE TRIGGER live_gb28181_channel_delete AFTER DELETE ON public.gb28181_channel REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('gb28181', 'device_id');

CREATE TRIGGER live_gb28181_channel_insert AFTER INSERT ON public.gb28181_channel REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('gb28181', 'device_id');

CREATE TRIGGER live_gb28181_channel_update AFTER UPDATE ON public.gb28181_channel REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('gb28181', 'device_id');

CREATE TRIGGER live_gb28181_device_delete AFTER DELETE ON public.gb28181_device REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('gb28181', 'id');

CREATE TRIGGER live_gb28181_device_insert AFTER INSERT ON public.gb28181_device REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('gb28181', 'id');

CREATE TRIGGER live_gb28181_device_update AFTER UPDATE ON public.gb28181_device REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('gb28181', 'id');

CREATE TRIGGER live_gb28181_stream_delete AFTER DELETE ON public.gb28181_stream REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('gb28181');

CREATE TRIGGER live_gb28181_stream_insert AFTER INSERT ON public.gb28181_stream REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('gb28181');

CREATE TRIGGER live_gb28181_stream_update AFTER UPDATE ON public.gb28181_stream REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('gb28181');

CREATE TRIGGER live_link_delete AFTER DELETE ON public.link REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('link', 'id');

CREATE TRIGGER live_link_insert AFTER INSERT ON public.link REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('link', 'id');

CREATE TRIGGER live_link_update AFTER UPDATE ON public.link REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('link', 'id');

CREATE TRIGGER live_open_access_key_delete AFTER DELETE ON public.open_access_key REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_open_access_key_device_delete AFTER DELETE ON public.open_access_key_device REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_open_access_key_device_insert AFTER INSERT ON public.open_access_key_device REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_open_access_key_device_update AFTER UPDATE ON public.open_access_key_device REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_open_access_key_insert AFTER INSERT ON public.open_access_key REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_open_access_key_update AFTER UPDATE ON public.open_access_key REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_open_access_log_delete AFTER DELETE ON public.open_access_log REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('access');

CREATE TRIGGER live_open_access_log_insert AFTER INSERT ON public.open_access_log REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('access');

CREATE TRIGGER live_open_access_log_update AFTER UPDATE ON public.open_access_log REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('access');

CREATE TRIGGER live_open_alert_record_delete AFTER DELETE ON public.open_alert_record REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('alert', 'id');

CREATE TRIGGER live_open_alert_record_insert AFTER INSERT ON public.open_alert_record REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('alert', 'id');

CREATE TRIGGER live_open_alert_record_update AFTER UPDATE ON public.open_alert_record REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('alert', 'id');

CREATE TRIGGER live_open_webhook_delete AFTER DELETE ON public.open_webhook REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('access');

CREATE TRIGGER live_open_webhook_insert AFTER INSERT ON public.open_webhook REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('access');

CREATE TRIGGER live_open_webhook_update AFTER UPDATE ON public.open_webhook REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('access');

CREATE TRIGGER live_protocol_config_delete AFTER DELETE ON public.protocol_config REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('protocol', 'id');

CREATE TRIGGER live_protocol_config_insert AFTER INSERT ON public.protocol_config REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('protocol', 'id');

CREATE TRIGGER live_protocol_config_update AFTER UPDATE ON public.protocol_config REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('protocol', 'id');

CREATE TRIGGER live_sys_department_delete AFTER DELETE ON public.sys_department REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_department_insert AFTER INSERT ON public.sys_department REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_department_update AFTER UPDATE ON public.sys_department REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_resource_grant_delete AFTER DELETE ON public.sys_resource_grant REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_resource_grant_insert AFTER INSERT ON public.sys_resource_grant REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_resource_grant_update AFTER UPDATE ON public.sys_resource_grant REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_role_delete AFTER DELETE ON public.sys_role REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_role_insert AFTER INSERT ON public.sys_role REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_role_update AFTER UPDATE ON public.sys_role REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_user_delete AFTER DELETE ON public.sys_user REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_user_insert AFTER INSERT ON public.sys_user REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_user_role_delete AFTER DELETE ON public.sys_user_role REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_user_role_insert AFTER INSERT ON public.sys_user_role REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_user_role_update AFTER UPDATE ON public.sys_user_role REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_sys_user_update AFTER UPDATE ON public.sys_user REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('auth');

CREATE TRIGGER live_vpn_network_delete AFTER DELETE ON public.vpn_network REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('vpn', 'id');

CREATE TRIGGER live_vpn_network_insert AFTER INSERT ON public.vpn_network REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('vpn', 'id');

CREATE TRIGGER live_vpn_network_update AFTER UPDATE ON public.vpn_network REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('vpn', 'id');

CREATE TRIGGER live_vpn_peer_delete AFTER DELETE ON public.vpn_peer REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('vpn', 'network_id');

CREATE TRIGGER live_vpn_peer_insert AFTER INSERT ON public.vpn_peer REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('vpn', 'network_id');

CREATE TRIGGER live_vpn_peer_update AFTER UPDATE ON public.vpn_peer REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('vpn', 'network_id');

CREATE TRIGGER live_vpn_route_delete AFTER DELETE ON public.vpn_route REFERENCING OLD TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('vpn', 'network_id');

CREATE TRIGGER live_vpn_route_insert AFTER INSERT ON public.vpn_route REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('vpn', 'network_id');

CREATE TRIGGER live_vpn_route_update AFTER UPDATE ON public.vpn_route REFERENCING NEW TABLE AS query_changed_rows FOR EACH STATEMENT EXECUTE FUNCTION public.publish_query_change('vpn', 'network_id');

CREATE TRIGGER lock_acquisition_configuration BEFORE INSERT OR DELETE OR UPDATE OF name, link_id, protocol_config_id, protocol_params, protocol_address, status, deleted_at ON public.device FOR EACH STATEMENT EXECUTE FUNCTION public.lock_acquisition_configuration();

CREATE TRIGGER lock_acquisition_configuration BEFORE INSERT OR DELETE OR UPDATE OF device_id, link_id, node_id, protocol_config_id, derived_config ON public.device_external_io FOR EACH STATEMENT EXECUTE FUNCTION public.lock_acquisition_configuration();

CREATE TRIGGER lock_acquisition_configuration BEFORE INSERT OR DELETE OR UPDATE OF device_id, point_id, node_id, kind, channel ON public.device_external_io_binding FOR EACH STATEMENT EXECUTE FUNCTION public.lock_acquisition_configuration();

CREATE TRIGGER lock_acquisition_configuration BEFORE INSERT OR DELETE OR UPDATE OF node_id, channel_id, config, wire_hex ON public.edge_dtu FOR EACH STATEMENT EXECUTE FUNCTION public.lock_acquisition_configuration();

CREATE TRIGGER lock_acquisition_configuration BEFORE INSERT OR DELETE OR UPDATE OF name, protocol, endpoint, execution, edge_node_id, status, debug_enabled, deleted_at ON public.link FOR EACH STATEMENT EXECUTE FUNCTION public.lock_acquisition_configuration();

CREATE TRIGGER lock_acquisition_configuration BEFORE INSERT OR DELETE OR UPDATE OF protocol, name, config, enabled, deleted_at ON public.protocol_config FOR EACH STATEMENT EXECUTE FUNCTION public.lock_acquisition_configuration();

CREATE TRIGGER refresh_device_external_io AFTER INSERT OR UPDATE OF protocol_config_id, node_id ON public.device_external_io FOR EACH ROW EXECUTE FUNCTION public.refresh_device_external_io();

CREATE TRIGGER refresh_external_io_scheme AFTER UPDATE OF config ON public.protocol_config FOR EACH ROW EXECUTE FUNCTION public.refresh_external_io_scheme();

CREATE TRIGGER refresh_mqtt_device_identity AFTER UPDATE OF config ON public.protocol_config FOR EACH ROW EXECUTE FUNCTION public.refresh_mqtt_device_identity();

CREATE TRIGGER vpn_peer_edge_selection_revision AFTER INSERT OR DELETE OR UPDATE ON public.vpn_peer_edge_selection FOR EACH ROW EXECUTE FUNCTION public.vpn_peer_edge_selection_revision();
END;
$initial$;)sql"),
    }),
    ruvia::db_migration({
        .id_ = "0002_outbox_delivery",
        .sql_ = R"sql(DO $migration$
DECLARE migrated text;
BEGIN
-- 0: durable business events (also accepts legacy notifications), 1: invalidations, 2: VPN.
ALTER TABLE public.outbox_event ADD COLUMN lane integer NOT NULL DEFAULT 0 CHECK (lane BETWEEN 0 AND 2),
    ADD COLUMN claim_id uuid;
CREATE FUNCTION public.route_vpn_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.lane := 2;
  RETURN NEW;
END $$;
CREATE TRIGGER route_vpn_event BEFORE INSERT ON public.outbox_event FOR EACH ROW
  WHEN (NEW.aggregate_type='vpn' AND NEW.event_type IN ('edge-capability','edge-config-result'))
  EXECUTE FUNCTION public.route_vpn_event();
UPDATE public.outbox_event SET lane=2 WHERE published_at IS NULL AND aggregate_type='vpn'
  AND event_type IN ('edge-capability','edge-config-result');

-- The row is a dirty bit until claimed. Invalidate an in-flight claim exactly once:
-- its eventual success or failure must not acknowledge a newer committed change.
CREATE UNIQUE INDEX outbox_dirty_entity ON public.outbox_event(aggregate_type,aggregate_id)
  WHERE lane=1 AND published_at IS NULL AND dead_lettered_at IS NULL;
CREATE FUNCTION public.enqueue_query_change(topic text, ids text[], operation text) RETURNS void LANGUAGE sql AS $$
  INSERT INTO public.outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,lane)
  SELECT gen_random_uuid(),'query.changed',topic,entity,operation,2,1
  FROM unnest(ids) entity ORDER BY entity
  ON CONFLICT (aggregate_type,aggregate_id) WHERE lane=1 AND published_at IS NULL AND dead_lettered_at IS NULL
  DO UPDATE SET claim_id=NULL,available_at=now() WHERE outbox_event.claim_id IS NOT NULL
$$;

-- Collapse pre-upgrade ready invalidations only. Leave delayed retries, dead letters
-- and reliable event identities intact. A single whole-topic wake covers old schema 1.
FOR migrated IN
  WITH stale AS (
    DELETE FROM public.outbox_event WHERE event_type='query.changed' AND published_at IS NULL
      AND dead_lettered_at IS NULL AND attempts=0 AND available_at<=now()
    RETURNING aggregate_type
  ) SELECT DISTINCT aggregate_type FROM stale
LOOP
  PERFORM public.enqueue_query_change(migrated,ARRAY[''],'UPDATE');
END LOOP;

CREATE OR REPLACE FUNCTION public.publish_query_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE ids text[];
BEGIN
  IF TG_NARGS > 1 THEN
    EXECUTE format('SELECT array_agg(entity) FROM (SELECT DISTINCT %I::text AS entity FROM query_changed_rows LIMIT 1001) s', TG_ARGV[1])
      INTO ids;
    IF ids IS NULL THEN RETURN NULL; END IF;
    IF cardinality(ids)>1000 OR array_position(ids,NULL) IS NOT NULL THEN ids:=ARRAY['']; END IF;
  ELSE
    IF NOT EXISTS (SELECT 1 FROM query_changed_rows) THEN RETURN NULL; END IF;
    ids:=ARRAY[''];
  END IF;
  PERFORM public.enqueue_query_change(TG_ARGV[0],ids,TG_OP);
  RETURN NULL;
END $$;
CREATE OR REPLACE FUNCTION public.publish_edge_task_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM public.enqueue_query_change(CASE WHEN task_type='io' THEN TG_ARGV[0] ELSE 'edge' END,
      array_agg(DISTINCT node_id::text),TG_OP)
  FROM query_changed_rows GROUP BY CASE WHEN task_type='io' THEN TG_ARGV[0] ELSE 'edge' END;
  RETURN NULL;
END $$;
CREATE OR REPLACE FUNCTION public.publish_edge_dtu_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP='UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF;
  PERFORM public.enqueue_query_change('edge-dtu',ARRAY[COALESCE(NEW.node_id,OLD.node_id)::text],TG_OP);
  RETURN NULL;
END $$;

DROP TRIGGER live_edge_node_update ON public.edge_node;
CREATE FUNCTION public.publish_edge_update() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE cursors text[] := ARRAY['reportReceivedAtMs','reportEpoch','reportSequence'];
BEGIN
  IF NEW.name IS DISTINCT FROM OLD.name THEN
    PERFORM public.enqueue_query_change('link',ARRAY[''],TG_OP);
  END IF;
  IF NEW.updated_at IS DISTINCT FROM OLD.updated_at OR NEW.capability-cursors IS DISTINCT FROM OLD.capability-cursors
     OR to_jsonb(NEW)-'capability' IS DISTINCT FROM to_jsonb(OLD)-'capability' THEN
    PERFORM public.enqueue_query_change('edge',ARRAY[NEW.id::text],TG_OP);
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER live_edge_node_update AFTER UPDATE ON public.edge_node FOR EACH ROW
  EXECUTE FUNCTION public.publish_edge_update();

DROP TRIGGER live_dead_letters ON public.outbox_event;
DROP FUNCTION public.publish_dead_letter_change();
DROP INDEX public.idx_outbox_event_pending;
CREATE INDEX idx_outbox_event_pending ON public.outbox_event(lane,available_at,occurred_at,id)
  WHERE published_at IS NULL AND dead_lettered_at IS NULL;
CREATE INDEX outbox_oldest ON public.outbox_event(occurred_at)
  WHERE published_at IS NULL AND dead_lettered_at IS NULL;
CREATE INDEX outbox_published ON public.outbox_event(published_at)
  WHERE published_at IS NOT NULL AND dead_lettered_at IS NULL;

-- A backend always writes the same stripe in a transaction. No global counter
-- lock in the producer path, and the sum is exact in the reader's MVCC snapshot.
CREATE TABLE public.outbox_count (stripe integer PRIMARY KEY, pending bigint NOT NULL, dead bigint NOT NULL);
INSERT INTO public.outbox_count SELECT 0,count(*) FILTER (WHERE dead_lettered_at IS NULL),
  count(*) FILTER (WHERE dead_lettered_at IS NOT NULL) FROM public.outbox_event WHERE published_at IS NULL;
CREATE FUNCTION public.track_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p bigint:=0; d bigint:=0; old_p bigint:=0; old_d bigint:=0;
BEGIN
  IF TG_OP<>'INSERT' THEN
    SELECT count(*) FILTER (WHERE dead_lettered_at IS NULL),count(*) FILTER (WHERE dead_lettered_at IS NOT NULL)
    INTO old_p,old_d FROM before_events WHERE published_at IS NULL;
  END IF;
  IF TG_OP<>'DELETE' THEN
    SELECT count(*) FILTER (WHERE dead_lettered_at IS NULL),count(*) FILTER (WHERE dead_lettered_at IS NOT NULL)
    INTO p,d FROM after_events WHERE published_at IS NULL;
  END IF;
  IF d+old_d>0 THEN PERFORM public.enqueue_query_change('system',ARRAY[''],TG_OP); END IF;
  IF (p,d) IS DISTINCT FROM (old_p,old_d) THEN
    INSERT INTO public.outbox_count VALUES(pg_backend_pid()%1024,p-old_p,d-old_d)
    ON CONFLICT (stripe) DO UPDATE SET pending=outbox_count.pending+excluded.pending,dead=outbox_count.dead+excluded.dead;
  END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER track_insert AFTER INSERT ON public.outbox_event REFERENCING NEW TABLE AS after_events
  FOR EACH STATEMENT EXECUTE FUNCTION public.track_outbox();
CREATE TRIGGER track_update AFTER UPDATE ON public.outbox_event REFERENCING OLD TABLE AS before_events NEW TABLE AS after_events
  FOR EACH STATEMENT EXECUTE FUNCTION public.track_outbox();
CREATE TRIGGER track_delete AFTER DELETE ON public.outbox_event REFERENCING OLD TABLE AS before_events
  FOR EACH STATEMENT EXECUTE FUNCTION public.track_outbox();

CREATE FUNCTION public.prune_outbox(days integer) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE lifetime interval:=make_interval(days=>days); due timestamptz;
BEGIN
  DELETE FROM public.outbox_event WHERE id IN (
    SELECT id FROM public.outbox_event WHERE published_at IS NOT NULL AND dead_lettered_at IS NULL
      AND published_at <= now()-lifetime ORDER BY published_at LIMIT 1000 FOR UPDATE SKIP LOCKED);
  DELETE FROM public.outbox_consumer_receipt WHERE (consumer_name,event_id) IN (
    SELECT consumer_name,event_id FROM public.outbox_consumer_receipt
      WHERE processed_at <= now()-lifetime ORDER BY processed_at LIMIT 1000 FOR UPDATE SKIP LOCKED);
  SELECT least((SELECT min(published_at) FROM public.outbox_event WHERE published_at IS NOT NULL AND dead_lettered_at IS NULL),
               (SELECT min(processed_at) FROM public.outbox_consumer_receipt),now())+lifetime INTO due;
  RETURN greatest(100,ceil(extract(epoch FROM due-clock_timestamp())*1000)::bigint);
END $$;
END;
$migration$;)sql",
    }),
    ruvia::db_migration({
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
    }),
    ruvia::db_migration({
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
    }),
    ruvia::db_migration({
        .id_ = "0005_delivery_fences",
        .sql_ = R"sql(DO $migration$
BEGIN
ALTER TABLE public.edge_config_revision
  ADD COLUMN empty_snapshot jsonb,
  ADD COLUMN delivery_generation bigint NOT NULL DEFAULT 0 CHECK (delivery_generation >= 0);

CREATE TABLE public.gb28181_owner_fence (
    identity text PRIMARY KEY,
    ticket uuid NOT NULL
);

-- The first retained delivery is the original immutable empty configuration.
UPDATE public.edge_config_revision r SET empty_snapshot = s.document::jsonb
FROM (
  SELECT DISTINCT ON (aggregate_id,payload->>'revision')
    aggregate_id,payload->>'revision' AS revision,payload->>'emptySnapshot' AS document
  FROM public.outbox_event
  WHERE event_type='edge.snapshot' AND aggregate_type='edge_node'
    AND jsonb_typeof(payload->'emptySnapshot')='string'
  ORDER BY aggregate_id,payload->>'revision',occurred_at,id
) s
WHERE r.item_count=0 AND r.node_id::text=s.aggregate_id AND r.revision::text=s.revision;

ALTER TABLE public.vpn_peer
  ADD COLUMN release_id uuid,
  ADD CONSTRAINT vpn_release_revoked CHECK (release_id IS NULL OR status='revoked');
DROP INDEX public.idx_vpn_peer_network_ip;
CREATE UNIQUE INDEX idx_vpn_peer_network_ip ON public.vpn_peer(network_id,assigned_ipv4)
  WHERE peer_type<>'windows' OR status<>'revoked' OR release_id IS NOT NULL;
CREATE UNIQUE INDEX vpn_pending_release ON public.vpn_peer(release_id) WHERE release_id IS NOT NULL;
CREATE FUNCTION public.stage_vpn_release() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.release_id:=gen_random_uuid();
  PERFORM public.enqueue_query_change('vpn-hub',ARRAY[''],TG_OP);
  RETURN NEW;
END $$;
CREATE TRIGGER stage_vpn_release BEFORE UPDATE OF status ON public.vpn_peer FOR EACH ROW
  WHEN (OLD.status<>'revoked' AND NEW.status='revoked') EXECUTE FUNCTION public.stage_vpn_release();
END;
$migration$;)sql",
    }),
};
// clang-format on

} // namespace service::config
