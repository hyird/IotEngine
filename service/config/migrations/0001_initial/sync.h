#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kSync = R"sql(
CREATE TABLE public.data_sync_rule (
    id uuid PRIMARY KEY,
    name varchar(128) NOT NULL,
    source_device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE CASCADE,
    source_point_id varchar(64) NOT NULL,
    target_device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE CASCADE,
    target_point_id varchar(64) NOT NULL,
    expression varchar(512) NOT NULL DEFAULT 'x',
    deadband double precision NOT NULL DEFAULT 0,
    status public.status_enum NOT NULL DEFAULT 'enabled',
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    lower_limit double precision,
    upper_limit double precision,
    CHECK ((source_device_id, source_point_id) <> (target_device_id, target_point_id)),
    CHECK (lower_limit > '-Infinity' AND lower_limit < 'Infinity'),
    CHECK (upper_limit > '-Infinity' AND upper_limit < 'Infinity'),
    CHECK (lower_limit <= upper_limit),
    CHECK (deadband >= 0 AND deadband < 'Infinity')
);

CREATE INDEX idx_data_sync_rule_source_status ON public.data_sync_rule (source_device_id, status) WHERE deleted_at IS NULL;
CREATE UNIQUE INDEX idx_data_sync_rule_name_active ON public.data_sync_rule (name) WHERE deleted_at IS NULL;
CREATE INDEX ON public.data_sync_rule (target_device_id) WHERE deleted_at IS NULL;

CREATE TABLE public.data_sync_state (
    rule_id uuid PRIMARY KEY REFERENCES public.data_sync_rule(id) ON DELETE CASCADE,
    observed_at_ms bigint NOT NULL DEFAULT 0,
    message_id uuid,
    source_value text,
    target_value text,
    command_id uuid,
    status varchar(16) NOT NULL DEFAULT 'IDLE',
    error text NOT NULL DEFAULT '',
    synced_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now(),
    clamped boolean NOT NULL DEFAULT false,
    CHECK (status IN ('IDLE', 'SUBMITTED', 'FAILED'))
);
)sql";

} // namespace service::config::migrations::initial
