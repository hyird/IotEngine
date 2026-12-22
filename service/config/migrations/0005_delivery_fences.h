#pragma once

#include <ruvia/db_migration.h>

namespace service::config::migrations {

// clang-format off
inline ruvia::db_migration deliveryFences() {
    return ruvia::db_migration({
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
    });
}

// clang-format on

} // namespace service::config::migrations
