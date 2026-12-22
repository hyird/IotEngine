#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kVpn = R"sql(
CREATE TABLE public.vpn_network (
    id uuid PRIMARY KEY,
    name varchar(100) NOT NULL,
    overlay_cidr varchar(18) NOT NULL,
    hub_public_key varchar(64) NOT NULL DEFAULT '',
    hub_endpoint varchar(255) NOT NULL DEFAULT '',
    hub_listen_port integer NOT NULL DEFAULT 51820 CHECK (hub_listen_port BETWEEN 1 AND 65535),
    status public.status_enum NOT NULL DEFAULT 'enabled',
    created_by uuid REFERENCES public.sys_user(id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    hub_private_key text NOT NULL DEFAULT ''
);

CREATE UNIQUE INDEX idx_vpn_network_name_active ON public.vpn_network (name) WHERE deleted_at IS NULL;
CREATE INDEX idx_vpn_network_status_active ON public.vpn_network (status) WHERE deleted_at IS NULL;
CREATE INDEX idx_vpn_network_created_by ON public.vpn_network (created_by) WHERE created_by IS NOT NULL;

INSERT INTO public.vpn_network (id, name, overlay_cidr)
VALUES ('00000000-0000-7000-8000-000000000004', 'iot-server', '100.96.0.0/16');

CREATE TABLE public.vpn_peer (
    id uuid PRIMARY KEY,
    network_id uuid NOT NULL REFERENCES public.vpn_network(id) ON DELETE CASCADE,
    peer_type varchar(16) NOT NULL,
    edge_node_id uuid REFERENCES public.edge_node(id) ON DELETE CASCADE,
    user_id uuid REFERENCES public.sys_user(id) ON DELETE CASCADE,
    name varchar(100) NOT NULL,
    public_key varchar(64) NOT NULL DEFAULT '',
    assigned_ipv4 inet NOT NULL CHECK (family(assigned_ipv4) = 4 AND masklen(assigned_ipv4) = 32),
    allowed_routes jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(allowed_routes) = 'array'),
    status varchar(16) NOT NULL DEFAULT 'active' CHECK (status IN ('pending', 'active', 'revoked')),
    config_revision bigint NOT NULL DEFAULT 1 CHECK (config_revision > 0),
    last_handshake_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    client_managed boolean NOT NULL DEFAULT false,
    release_id uuid,
    CONSTRAINT ck_vpn_peer_subject CHECK (
        (peer_type = 'edge' AND edge_node_id IS NOT NULL AND user_id IS NULL AND NOT client_managed)
        OR (peer_type = 'windows' AND edge_node_id IS NULL AND user_id IS NOT NULL)
    ),
    CONSTRAINT vpn_release_revoked CHECK (release_id IS NULL OR status = 'revoked'),
    UNIQUE (network_id, id, peer_type)
);

CREATE UNIQUE INDEX idx_vpn_peer_edge ON public.vpn_peer (edge_node_id, network_id) WHERE edge_node_id IS NOT NULL;
CREATE INDEX idx_vpn_peer_user ON public.vpn_peer (user_id) WHERE user_id IS NOT NULL;
CREATE INDEX idx_vpn_peer_network_status ON public.vpn_peer (network_id, status);
CREATE UNIQUE INDEX idx_vpn_peer_public_key ON public.vpn_peer (public_key) WHERE public_key <> '';
CREATE UNIQUE INDEX vpn_pending_release ON public.vpn_peer (release_id) WHERE release_id IS NOT NULL;
-- Edge reservations survive revocation. Windows addresses become reusable only after Hub removal.
CREATE UNIQUE INDEX idx_vpn_peer_network_ip ON public.vpn_peer (network_id, assigned_ipv4)
    WHERE peer_type <> 'windows' OR status <> 'revoked' OR release_id IS NOT NULL;

CREATE TABLE public.vpn_peer_edge_selection (
    peer_id uuid NOT NULL REFERENCES public.vpn_peer(id) ON DELETE CASCADE,
    edge_node_id uuid NOT NULL REFERENCES public.edge_node(id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (peer_id, edge_node_id)
);

CREATE INDEX idx_vpn_peer_edge_selection_edge ON public.vpn_peer_edge_selection (edge_node_id);

CREATE TABLE public.vpn_route (
    id uuid PRIMARY KEY,
    network_id uuid NOT NULL,
    edge_peer_id uuid NOT NULL,
    edge_peer_type varchar(16) NOT NULL DEFAULT 'edge' CHECK (edge_peer_type = 'edge'),
    lan_interface varchar(32) NOT NULL,
    target_cidr varchar(18) NOT NULL,
    virtual_cidr varchar(18) NOT NULL,
    mode varchar(16) NOT NULL DEFAULT 'nat',
    nat_mode varchar(16) NOT NULL DEFAULT 'masquerade',
    status varchar(16) NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'error', 'disabled')),
    enabled boolean NOT NULL DEFAULT true,
    last_error text NOT NULL DEFAULT '',
    created_by uuid REFERENCES public.sys_user(id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ck_vpn_route_mode_nat CHECK (
        (mode = 'nat' AND nat_mode = 'masquerade') OR (mode = 'routed' AND nat_mode = 'none')
    ),
    FOREIGN KEY (network_id, edge_peer_id, edge_peer_type)
        REFERENCES public.vpn_peer(network_id, id, peer_type) ON DELETE CASCADE,
    UNIQUE (edge_peer_id, target_cidr),
    UNIQUE (network_id, virtual_cidr)
);

CREATE INDEX idx_vpn_route_edge_peer ON public.vpn_route (edge_peer_id, enabled);
CREATE INDEX idx_vpn_route_network ON public.vpn_route (network_id, enabled);
CREATE INDEX idx_vpn_route_created_by ON public.vpn_route (created_by) WHERE created_by IS NOT NULL;

CREATE FUNCTION public.stage_vpn_release() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.release_id := gen_random_uuid();
    PERFORM public.enqueue_query_change('vpn-hub', ARRAY[''], TG_OP);
    RETURN NEW;
END;
$$;

CREATE TRIGGER stage_vpn_release BEFORE UPDATE OF status ON public.vpn_peer
    FOR EACH ROW WHEN (OLD.status <> 'revoked' AND NEW.status = 'revoked')
    EXECUTE FUNCTION public.stage_vpn_release();

CREATE FUNCTION public.vpn_peer_edge_selection_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE public.vpn_peer SET config_revision = config_revision + 1, updated_at = now()
    WHERE id IN (OLD.peer_id, NEW.peer_id);
    RETURN NULL;
END;
$$;

CREATE TRIGGER vpn_peer_edge_selection_revision AFTER INSERT OR DELETE OR UPDATE ON public.vpn_peer_edge_selection
    FOR EACH ROW EXECUTE FUNCTION public.vpn_peer_edge_selection_revision();

CREATE FUNCTION public.vpn_desktop_user_authorized(subject_id uuid) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT NOT EXISTS (
        SELECT 1
        FROM (VALUES ('iot:vpn:query'), ('iot:vpn:enroll'), ('iot:edge:query')) required(permission)
        WHERE NOT EXISTS (
            SELECT 1
            FROM public.sys_user_role membership
            JOIN public.sys_user account ON account.id = membership.user_id
            JOIN public.sys_role role ON role.id = membership.role_id
            WHERE membership.user_id = subject_id
              AND account.status = 'enabled' AND account.deleted_at IS NULL
              AND role.status = 'enabled' AND role.deleted_at IS NULL
              AND (role.code = 'superadmin' OR role.permissions ? '*' OR role.permissions ? required.permission)
        )
    );
$$;

CREATE VIEW public.vpn_effective_edge_access AS
SELECT source.id AS peer_id, source.network_id, edge_peer.id AS edge_peer_id,
       edge.id AS edge_node_id, host(edge_peer.assigned_ipv4) AS edge_address
FROM public.vpn_peer source
JOIN public.vpn_network network ON network.id = source.network_id
JOIN public.vpn_peer edge_peer ON edge_peer.network_id = source.network_id
    AND edge_peer.peer_type = 'edge' AND edge_peer.status = 'active'
JOIN public.edge_node edge ON edge.id = edge_peer.edge_node_id AND edge.enrollment_status = 'approved'
WHERE source.status = 'active' AND network.status = 'enabled' AND network.deleted_at IS NULL
  AND (NOT source.client_managed OR (
      public.vpn_desktop_user_authorized(source.user_id) AND EXISTS (
          SELECT 1 FROM public.vpn_peer_edge_selection selection
          WHERE selection.peer_id = source.id AND selection.edge_node_id = edge.id
      )
  ));

CREATE VIEW public.vpn_effective_route_access AS
SELECT access.peer_id, route.virtual_cidr
FROM public.vpn_effective_edge_access access
JOIN public.vpn_route route ON route.network_id = access.network_id AND route.edge_peer_id = access.edge_peer_id
WHERE route.enabled AND route.status = 'active';
)sql";

} // namespace service::config::migrations::initial
