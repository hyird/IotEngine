#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kOpenAccess = R"sql(
CREATE TABLE public.open_access_key (
    id uuid PRIMARY KEY,
    name varchar(64) NOT NULL,
    access_key_prefix varchar(16) NOT NULL,
    access_key_hash varchar(64) NOT NULL,
    status public.status_enum NOT NULL DEFAULT 'enabled',
    scopes jsonb NOT NULL DEFAULT '[]',
    expires_at timestamptz,
    last_used_at timestamptz,
    last_used_ip varchar(64),
    remark varchar(200),
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (jsonb_typeof(scopes) = 'array')
);

CREATE INDEX idx_open_access_key_active ON public.open_access_key (status, expires_at) WHERE deleted_at IS NULL;
CREATE UNIQUE INDEX idx_open_access_key_hash ON public.open_access_key (access_key_hash);
CREATE UNIQUE INDEX idx_open_access_key_name_active ON public.open_access_key (name) WHERE deleted_at IS NULL;

CREATE TABLE public.open_access_key_device (
    access_key_id uuid NOT NULL REFERENCES public.open_access_key(id) ON DELETE CASCADE,
    device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (access_key_id, device_id)
);

CREATE INDEX idx_open_access_key_device_device ON public.open_access_key_device (device_id);

CREATE TABLE public.open_webhook (
    id uuid PRIMARY KEY,
    access_key_id uuid NOT NULL REFERENCES public.open_access_key(id) ON DELETE CASCADE,
    name varchar(64) NOT NULL,
    url text NOT NULL,
    status public.status_enum NOT NULL DEFAULT 'enabled',
    secret text,
    headers jsonb NOT NULL DEFAULT '{}',
    event_types jsonb NOT NULL DEFAULT '["device.data.reported"]',
    timeout_seconds integer NOT NULL DEFAULT 5,
    last_triggered_at timestamptz,
    last_success_at timestamptz,
    last_failure_at timestamptz,
    last_http_status integer,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    skip_tls_verify boolean NOT NULL DEFAULT false,
    CHECK (jsonb_typeof(event_types) = 'array'),
    CHECK (jsonb_typeof(headers) = 'object'),
    CHECK (timeout_seconds BETWEEN 1 AND 30)
);

CREATE INDEX idx_open_webhook_active ON public.open_webhook (access_key_id, status) WHERE deleted_at IS NULL;
CREATE UNIQUE INDEX idx_open_webhook_name_active ON public.open_webhook (access_key_id, name) WHERE deleted_at IS NULL;

CREATE TABLE public.open_mqtt (
    id uuid PRIMARY KEY,
    access_key_id uuid NOT NULL REFERENCES public.open_access_key(id) ON DELETE CASCADE,
    name varchar(64) NOT NULL,
    broker_url text NOT NULL,
    username text,
    password text,
    status public.status_enum NOT NULL DEFAULT 'enabled',
    event_types jsonb NOT NULL DEFAULT '["device.data.reported"]',
    timeout_seconds integer NOT NULL DEFAULT 5,
    last_triggered_at timestamptz,
    last_success_at timestamptz,
    last_failure_at timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (timeout_seconds BETWEEN 1 AND 30),
    CHECK (jsonb_typeof(event_types) = 'array')
);

CREATE UNIQUE INDEX idx_open_mqtt_name_active ON public.open_mqtt (access_key_id, name) WHERE deleted_at IS NULL;

CREATE TABLE public.open_access_log (
    id uuid PRIMARY KEY,
    access_key_id uuid REFERENCES public.open_access_key(id) ON DELETE SET NULL,
    webhook_id uuid REFERENCES public.open_webhook(id) ON DELETE SET NULL,
    direction varchar(20) NOT NULL,
    action varchar(50) NOT NULL,
    event_type varchar(100),
    status varchar(20) NOT NULL,
    http_method varchar(10),
    target text,
    request_ip varchar(64),
    http_status integer,
    device_id uuid REFERENCES public.device(id) ON DELETE SET NULL,
    device_code varchar(100),
    message text,
    request_payload jsonb NOT NULL DEFAULT '{}',
    response_payload jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    mqtt_id uuid REFERENCES public.open_mqtt(id) ON DELETE SET NULL,
    CHECK (direction IN ('pull', 'push')),
    CHECK (jsonb_typeof(request_payload) = 'object'),
    CHECK (jsonb_typeof(response_payload) = 'object'),
    CHECK (status IN ('success', 'failed'))
);

CREATE INDEX idx_open_access_log_device_time ON public.open_access_log (device_id, created_at DESC, id DESC) WHERE device_id IS NOT NULL;
CREATE INDEX idx_open_access_log_key_time ON public.open_access_log (access_key_id, created_at DESC, id DESC) WHERE access_key_id IS NOT NULL;
CREATE INDEX idx_open_access_log_time ON public.open_access_log (created_at DESC, id DESC);
CREATE INDEX idx_open_access_log_webhook_time ON public.open_access_log (webhook_id, created_at DESC, id DESC) WHERE webhook_id IS NOT NULL;
CREATE INDEX ON public.open_access_log (mqtt_id, created_at DESC, id DESC) WHERE mqtt_id IS NOT NULL;
)sql";

} // namespace service::config::migrations::initial
