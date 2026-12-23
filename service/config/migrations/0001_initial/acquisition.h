#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kAcquisition = R"sql(
CREATE TABLE public.edge_config_revision (
    node_id uuid NOT NULL REFERENCES public.edge_node(id) ON DELETE CASCADE,
    revision bigint NOT NULL,
    sha256 varchar(64) NOT NULL,
    -- 业务内容摘要，与版本号无关；用于判断下发内容是否仍与当前配置一致。
    content_sha256 varchar(64) NOT NULL,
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
    CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (status IN ('pending', 'applied', 'rejected')),
    CHECK ((jsonb_array_length(payload -> 'wires') = item_count + 2) IS TRUE)
);

-- Empty revisions have the same digest, but distinct begin and commit frames.
CREATE UNIQUE INDEX edge_config_revision_digest ON public.edge_config_revision (node_id, sha256)
    WHERE item_count > 0;
)sql";

} // namespace service::config::migrations::initial
