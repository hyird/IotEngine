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
    payload jsonb NOT NULL,
    delivery_generation bigint NOT NULL DEFAULT 0 CHECK (delivery_generation >= 0),
    PRIMARY KEY (node_id, revision),
    CHECK (item_count BETWEEN 0 AND 512),
    CHECK (revision > 0),
    CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (status IN ('pending', 'applied', 'rejected')),
    CHECK ((jsonb_typeof(payload -> 'epoch') = 'number') IS TRUE),
    CHECK ((jsonb_array_length(payload -> 'wires') = item_count + 2) IS TRUE)
);

-- Empty revisions have the same digest, but distinct begin and commit frames.
CREATE UNIQUE INDEX edge_config_revision_digest ON public.edge_config_revision (node_id, sha256)
    WHERE item_count > 0;

CREATE TABLE public.edge_acquisition_epoch (
    node_id uuid PRIMARY KEY REFERENCES public.edge_node(id) ON DELETE CASCADE,
    epoch bigint NOT NULL DEFAULT 0,
    CHECK (epoch >= 0)
);

CREATE TABLE public.edge_acquisition_sample (
    node_id uuid NOT NULL,
    revision bigint NOT NULL,
    device_id uuid NOT NULL,
    record_id uuid NOT NULL,
    observed_at_ms bigint NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (node_id, revision, device_id, record_id),
    FOREIGN KEY (node_id, revision) REFERENCES public.edge_config_revision(node_id, revision) ON DELETE CASCADE
);

CREATE INDEX edge_acquisition_sample_timeline ON public.edge_acquisition_sample
    (node_id, revision, device_id, observed_at_ms, record_id);

-- Every replay fetches the payload; keep compressed samples inline when possible.
ALTER TABLE public.edge_acquisition_sample ALTER COLUMN payload SET STORAGE MAIN;
IF EXISTS (SELECT FROM pg_settings WHERE name = 'default_toast_compression' AND 'lz4' = ANY(enumvals)) THEN
    ALTER TABLE public.edge_acquisition_sample ALTER COLUMN payload SET COMPRESSION lz4;
END IF;

-- The last segment is the cursor. Once full it remains a sparse restart point.
CREATE TABLE public.edge_replay_checkpoint (
    node_id uuid NOT NULL,
    revision bigint NOT NULL,
    device_id uuid NOT NULL,
    segment_no bigint NOT NULL CHECK (segment_no >= 0),
    segment_samples integer NOT NULL CHECK (segment_samples BETWEEN 1 AND 256),
    observed_at_ms bigint NOT NULL,
    record_id uuid NOT NULL,
    state jsonb NOT NULL,
    PRIMARY KEY (node_id, revision, device_id, segment_no),
    FOREIGN KEY (node_id, revision) REFERENCES public.edge_config_revision(node_id, revision) ON DELETE CASCADE
);

CREATE INDEX edge_replay_checkpoint_timeline ON public.edge_replay_checkpoint
    (node_id, revision, device_id, observed_at_ms, record_id) WHERE segment_samples = 256;
)sql";

} // namespace service::config::migrations::initial
