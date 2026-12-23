#pragma once

#include <string_view>

namespace service::config::migrations::database_paths {

inline constexpr std::string_view kReplay = R"sql(
-- Existing heads remain valid. Count new samples from the upgrade until the
-- first segment is sealed; older late arrivals can still replay the journal.
ALTER TABLE public.edge_acquisition_calculation
    ADD COLUMN segment_samples integer NOT NULL DEFAULT 0 CHECK (segment_samples BETWEEN 0 AND 255);

CREATE TABLE public.edge_acquisition_segment (
    node_id uuid NOT NULL,
    digest varchar(64) NOT NULL,
    device_id uuid NOT NULL,
    observed_at_ms bigint NOT NULL,
    record_id uuid NOT NULL,
    state jsonb NOT NULL,
    PRIMARY KEY (node_id, digest, device_id, observed_at_ms, record_id),
    FOREIGN KEY (node_id, digest) REFERENCES public.edge_acquisition_snapshot(node_id, digest) ON DELETE CASCADE
);
)sql";

} // namespace service::config::migrations::database_paths
