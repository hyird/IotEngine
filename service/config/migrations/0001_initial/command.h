#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kCommand = R"sql(
CREATE TABLE public.command_request (
    id uuid PRIMARY KEY,
    actor text NOT NULL,
    idempotency_key uuid NOT NULL,
    device_id uuid NOT NULL REFERENCES public.device(id),
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (actor, idempotency_key),
    UNIQUE (device_id, id)
);

CREATE TABLE public.command_operation (
    id uuid PRIMARY KEY,
    request_id uuid NOT NULL,
    ordinal integer NOT NULL CHECK (ordinal >= 0),
    device_id uuid NOT NULL,
    device_code text NOT NULL,
    protocol text NOT NULL,
    status text NOT NULL,
    reason text NOT NULL DEFAULT '',
    elements jsonb NOT NULL DEFAULT '[]'::jsonb,
    actual_values jsonb NOT NULL DEFAULT '[]'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    model_id uuid,
    UNIQUE (request_id, ordinal),
    FOREIGN KEY (device_id, request_id) REFERENCES public.command_request(device_id, id),
    CONSTRAINT command_operation_status_check CHECK (
        (completed_at IS NULL AND status IN ('ACCEPTED', 'DISPATCHING', 'AWAITING_RESULT')) OR
        (completed_at IS NOT NULL AND status IN ('SUCCEEDED', 'REJECTED', 'UNKNOWN', 'READBACK_MISMATCH', 'FAILED'))
    )
);

CREATE INDEX idx_command_operation_device ON public.command_operation (device_id, created_at DESC);
CREATE INDEX idx_command_operation_active ON public.command_operation (status, created_at, id)
    WHERE completed_at IS NULL;

CREATE TABLE public.command_attempt (
    operation_id uuid PRIMARY KEY REFERENCES public.command_operation(id),
    queue_key text NOT NULL,
    queue_kind text NOT NULL CHECK (queue_kind IN ('stream', 'list')),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'array'),
    submitted_by text NOT NULL,
    node_id text NOT NULL DEFAULT '',
    max_length integer NOT NULL CHECK (max_length > 0),
    claimed_at timestamptz,
    dispatched_at timestamptz,
    sent_at timestamptz,
    deadline timestamptz NOT NULL DEFAULT now() + interval '1 minute'
);
)sql";

} // namespace service::config::migrations::initial
