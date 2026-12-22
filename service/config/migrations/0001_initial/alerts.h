#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kAlerts = R"sql(
CREATE TABLE public.alert_rule_template (
    id uuid PRIMARY KEY,
    name varchar(128) NOT NULL,
    category varchar(64),
    description varchar(500),
    severity varchar(20) NOT NULL,
    conditions jsonb NOT NULL,
    logic varchar(8) NOT NULL DEFAULT 'and',
    silence_duration integer NOT NULL DEFAULT 300,
    recovery_condition varchar(32) NOT NULL DEFAULT 'reverse',
    recovery_wait_seconds integer NOT NULL DEFAULT 60,
    applicable_protocols jsonb NOT NULL DEFAULT '[]',
    protocol_config_id uuid REFERENCES public.protocol_config(id) ON DELETE SET NULL,
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (jsonb_typeof(applicable_protocols) = 'array'),
    CHECK (jsonb_typeof(conditions) = 'array'),
    CHECK (logic IN ('and', 'or')),
    CHECK (recovery_wait_seconds BETWEEN 0 AND 86400),
    CHECK (severity IN ('critical', 'warning', 'info')),
    CHECK (silence_duration BETWEEN 0 AND 86400)
);

CREATE INDEX idx_alert_template_category ON public.alert_rule_template (category) WHERE deleted_at IS NULL;
CREATE UNIQUE INDEX idx_alert_template_name_active ON public.alert_rule_template (name) WHERE deleted_at IS NULL;
CREATE INDEX ON public.alert_rule_template (protocol_config_id) WHERE protocol_config_id IS NOT NULL;

CREATE TABLE public.alert_rule (
    id uuid PRIMARY KEY,
    name varchar(128) NOT NULL,
    device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE CASCADE,
    severity varchar(20) NOT NULL,
    conditions jsonb NOT NULL,
    logic varchar(8) NOT NULL DEFAULT 'and',
    silence_duration integer NOT NULL DEFAULT 300,
    recovery_condition varchar(32) NOT NULL DEFAULT 'reverse',
    recovery_wait_seconds integer NOT NULL DEFAULT 60,
    status public.status_enum NOT NULL DEFAULT 'enabled',
    remark varchar(500),
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (jsonb_typeof(conditions) = 'array'),
    CHECK (logic IN ('and', 'or')),
    CHECK (recovery_wait_seconds BETWEEN 0 AND 86400),
    CHECK (severity IN ('critical', 'warning', 'info')),
    CHECK (silence_duration BETWEEN 0 AND 86400)
);

CREATE INDEX idx_alert_rule_enabled_device ON public.alert_rule (device_id) WHERE deleted_at IS NULL AND status = 'enabled';
CREATE UNIQUE INDEX idx_alert_rule_name_device_active ON public.alert_rule (device_id, name) WHERE deleted_at IS NULL;
CREATE INDEX idx_alert_rule_status ON public.alert_rule (status) WHERE deleted_at IS NULL;

CREATE TABLE public.alert_rule_state (
    rule_id uuid PRIMARY KEY REFERENCES public.alert_rule(id) ON DELETE CASCADE,
    matched boolean NOT NULL DEFAULT false,
    recovery_started_at timestamptz,
    last_evaluated_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE public.alert_input_state (
    device_id uuid PRIMARY KEY REFERENCES public.device(id),
    observed_at_ms bigint NOT NULL,
    message_id uuid NOT NULL,
    data jsonb NOT NULL,
    previous_data jsonb NOT NULL
);

CREATE TABLE public.alert_evaluation_receipt (
    message_id uuid PRIMARY KEY,
    device_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_alert_evaluation_receipt_created ON public.alert_evaluation_receipt (created_at);

CREATE TABLE public.alert_event_outbox (
    event_id uuid NOT NULL,
    event_type varchar(64) NOT NULL,
    rule_id uuid NOT NULL,
    device_id uuid NOT NULL,
    device_code varchar(255) NOT NULL DEFAULT '',
    occurred_at_ms bigint NOT NULL,
    data jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, event_type)
);

CREATE INDEX idx_alert_event_outbox_created ON public.alert_event_outbox (created_at, event_id);

CREATE TABLE public.open_alert_record (
    id uuid PRIMARY KEY,
    rule_id uuid REFERENCES public.alert_rule(id) ON DELETE SET NULL,
    device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE CASCADE,
    severity varchar(20) NOT NULL,
    status varchar(20) NOT NULL,
    message text NOT NULL,
    detail jsonb NOT NULL DEFAULT '{}',
    triggered_at timestamptz NOT NULL,
    resolved_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    acknowledged_at timestamptz,
    acknowledged_by uuid REFERENCES public.sys_user(id) ON DELETE SET NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (jsonb_typeof(detail) = 'object'),
    CHECK (severity IN ('critical', 'warning', 'info')),
    CHECK (status IN ('active', 'acknowledged', 'resolved'))
);

CREATE INDEX idx_open_alert_device_time ON public.open_alert_record (device_id, triggered_at DESC);
CREATE UNIQUE INDEX idx_open_alert_one_unresolved_rule ON public.open_alert_record (rule_id) WHERE rule_id IS NOT NULL AND (status IN ('active', 'acknowledged'));
CREATE INDEX idx_open_alert_resolved_time ON public.open_alert_record (resolved_at DESC) WHERE status = 'resolved';
CREATE INDEX idx_open_alert_rule_time ON public.open_alert_record (rule_id, triggered_at DESC);
CREATE INDEX idx_open_alert_status_time ON public.open_alert_record (status, triggered_at DESC);
CREATE INDEX idx_open_alert_time ON public.open_alert_record (triggered_at DESC, id DESC);
CREATE INDEX idx_open_alert_unresolved_summary ON public.open_alert_record (severity, device_id) WHERE status IN ('active', 'acknowledged');
)sql";

} // namespace service::config::migrations::initial
