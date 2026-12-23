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
    queue_key text CHECK (queue_key <> ''),
    queue_kind text CHECK (queue_kind IN ('stream', 'list')),
    payload jsonb CHECK (jsonb_typeof(payload) = 'array'),
    node_id uuid,
    max_length integer CHECK (max_length > 0),
    claimed_at timestamptz,
    dispatched_at timestamptz,
    sent_at timestamptz,
    deadline timestamptz,
    UNIQUE (request_id, ordinal),
    FOREIGN KEY (device_id, request_id) REFERENCES public.command_request(device_id, id),
    -- An operation without a delivery is visible to status readers but never scheduled.
    CONSTRAINT command_operation_delivery_check CHECK (
        ROW(queue_key, queue_kind, payload, node_id, max_length, claimed_at, dispatched_at, sent_at, deadline) IS NULL OR
        (ROW(queue_key, queue_kind, payload, max_length, deadline) IS NOT NULL
         AND (queue_kind = 'list') = (node_id IS NOT NULL)
         AND (node_id IS NOT NULL OR sent_at IS NULL))
    ),
    CONSTRAINT command_operation_status_check CHECK (
        (completed_at IS NULL AND status IN ('ACCEPTED', 'DISPATCHING', 'AWAITING_RESULT')) OR
        (completed_at IS NOT NULL AND status IN ('SUCCEEDED', 'REJECTED', 'UNKNOWN', 'READBACK_MISMATCH', 'FAILED'))
    )
);

CREATE INDEX idx_command_operation_device ON public.command_operation (device_id, created_at DESC);
CREATE INDEX idx_command_operation_pending ON public.command_operation (status, created_at, id)
    WHERE completed_at IS NULL AND deadline IS NOT NULL AND claimed_at IS NULL;
CREATE INDEX idx_command_operation_deadline ON public.command_operation (deadline, id)
    WHERE completed_at IS NULL AND deadline IS NOT NULL;
)sql";

} // namespace service::config::migrations::initial
