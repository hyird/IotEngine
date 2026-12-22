#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kAcquisition = R"sql(
CREATE TABLE public.edge_config_revision (
    node_id uuid NOT NULL REFERENCES public.edge_node(id) ON DELETE CASCADE,
    revision bigint NOT NULL,
    sha256 varchar(64) NOT NULL,
    item_count integer NOT NULL,
    status varchar(20) NOT NULL DEFAULT 'pending',
    message varchar(256) NOT NULL DEFAULT '',
    created_by uuid REFERENCES public.sys_user(id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    empty_snapshot jsonb,
    delivery_generation bigint NOT NULL DEFAULT 0 CHECK (delivery_generation >= 0),
    PRIMARY KEY (node_id, revision),
    CHECK (item_count BETWEEN 0 AND 512),
    CHECK (revision > 0),
    CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (status IN ('pending', 'applied', 'rejected')),
    CHECK ((item_count = 0) = (empty_snapshot IS NOT NULL)),
    CHECK (empty_snapshot IS NULL OR (jsonb_typeof(empty_snapshot -> 'epoch') = 'number') IS TRUE)
);

CREATE INDEX idx_edge_config_revision_created ON public.edge_config_revision (node_id, created_at DESC);

CREATE TABLE public.edge_acquisition_epoch (
    node_id uuid PRIMARY KEY REFERENCES public.edge_node(id) ON DELETE CASCADE,
    epoch bigint NOT NULL DEFAULT 0,
    CHECK (epoch >= 0)
);

CREATE TABLE public.edge_acquisition_snapshot (
    node_id uuid NOT NULL REFERENCES public.edge_node(id) ON DELETE CASCADE,
    digest varchar(64) NOT NULL,
    revision bigint NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (node_id, digest),
    UNIQUE (node_id, revision),
    CHECK ((jsonb_typeof(payload -> 'epoch') = 'number') IS TRUE),
    CHECK (revision > 0)
);

CREATE TABLE public.edge_acquisition_calculation (
    node_id uuid NOT NULL,
    digest varchar(64) NOT NULL,
    device_id uuid NOT NULL,
    record_id uuid NOT NULL,
    observed_at_ms bigint NOT NULL,
    state jsonb NOT NULL,
    PRIMARY KEY (node_id, digest, device_id),
    FOREIGN KEY (node_id, digest) REFERENCES public.edge_acquisition_snapshot(node_id, digest) ON DELETE CASCADE
);

CREATE TABLE public.edge_acquisition_sample (
    node_id uuid NOT NULL,
    digest varchar(64) NOT NULL,
    device_id uuid NOT NULL,
    record_id uuid NOT NULL,
    observed_at_ms bigint NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (node_id, digest, device_id, record_id),
    FOREIGN KEY (node_id, digest) REFERENCES public.edge_acquisition_snapshot(node_id, digest) ON DELETE CASCADE
);

CREATE INDEX edge_acquisition_sample_timeline ON public.edge_acquisition_sample (node_id, digest, device_id, observed_at_ms, record_id);
)sql";

} // namespace service::config::migrations::initial
