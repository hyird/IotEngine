#pragma once

#include <string>

#include "service/common/database/advisory_lock.h"

namespace service::config::migrations::initial {

inline void appendExternalIo(std::string& sql) {
    sql.append(R"sql(
CREATE FUNCTION public.guard_device_external_io() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM public.device d
        JOIN public.link l ON l.id = d.link_id
        JOIN public.edge_node n ON n.id = l.edge_node_id
        JOIN public.protocol_config p ON p.id = NEW.protocol_config_id
        WHERE d.id = NEW.device_id AND d.link_id = NEW.link_id AND d.deleted_at IS NULL
          AND l.execution = 'edge' AND l.deleted_at IS NULL AND n.id = NEW.node_id
          AND n.enrollment_status = 'approved' AND n.capability#>'{externalIo,supported}' = 'true'::jsonb
          AND p.protocol = 'ExternalIO' AND p.enabled AND p.deleted_at IS NULL
          AND jsonb_typeof(p.config->'points') = 'array' AND p.config->'points' <> '[]'::jsonb
          AND (NOT (p.config ? 'edgeNodeModel') OR p.config->>'edgeNodeModel' = n.model)
          AND (l.protocol <> 'ExternalIO' OR
               (d.protocol_config_id = p.id AND n.capability->'protocols' ? 'ExternalIO'))
        FOR SHARE
    ) THEN
        RAISE EXCEPTION 'external IO requires an active IO model and an edge device'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_device_external_io
BEFORE INSERT OR UPDATE OF device_id, link_id, node_id, protocol_config_id ON public.device_external_io
FOR EACH ROW EXECUTE FUNCTION public.guard_device_external_io();

CREATE FUNCTION public.guard_device_external_io_node() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.deleted_at IS NOT NULL THEN
        DELETE FROM public.device_external_io WHERE device_id = OLD.id;
    ELSIF EXISTS (
        SELECT FROM public.device_external_io s
        JOIN public.link l ON l.id = NEW.link_id
        WHERE s.device_id = OLD.id AND (
            l.edge_node_id IS DISTINCT FROM s.node_id OR
            (l.protocol = 'ExternalIO' AND NEW.protocol_config_id <> s.protocol_config_id)
        )
    ) THEN
        RAISE EXCEPTION 'remove external IO before changing the edge node or standalone model'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_device_external_io_node
BEFORE UPDATE OF link_id, protocol_config_id, deleted_at ON public.device
FOR EACH ROW WHEN (OLD.deleted_at IS NULL AND
    (NEW.deleted_at IS NOT NULL OR NEW.link_id <> OLD.link_id OR NEW.protocol_config_id <> OLD.protocol_config_id))
EXECUTE FUNCTION public.guard_device_external_io_node();

CREATE FUNCTION public.guard_link_external_io_node() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM public.device_external_io WHERE link_id = OLD.id) THEN
        RAISE EXCEPTION 'remove external IO before changing its edge link' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_link_external_io_node
BEFORE UPDATE OF edge_node_id, execution, deleted_at ON public.link
FOR EACH ROW WHEN (OLD.edge_node_id IS NOT NULL AND
    (OLD.edge_node_id, OLD.execution, OLD.deleted_at) IS DISTINCT FROM
    (NEW.edge_node_id, NEW.execution, NEW.deleted_at))
EXECUTE FUNCTION public.guard_link_external_io_node();

CREATE FUNCTION public.guard_external_io_protocol() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (
        SELECT FROM public.device_external_io s
        JOIN public.edge_node n ON n.id = s.node_id
        WHERE s.protocol_config_id = OLD.id AND (
            NEW.protocol <> 'ExternalIO' OR NOT NEW.enabled OR NEW.deleted_at IS NOT NULL OR
            NEW.config->>'edgeNodeModel' IS DISTINCT FROM n.model
        )
    ) THEN
        RAISE EXCEPTION 'remove device IO associations before disabling or replacing their model'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_external_io_protocol
BEFORE UPDATE OF protocol, enabled, deleted_at, config ON public.protocol_config
FOR EACH ROW WHEN (OLD.protocol = 'ExternalIO' AND (
    NEW.protocol <> OLD.protocol OR NOT NEW.enabled OR NEW.deleted_at IS NOT NULL OR
    NEW.config->'edgeNodeModel' IS DISTINCT FROM OLD.config->'edgeNodeModel'
)) EXECUTE FUNCTION public.guard_external_io_protocol();

CREATE FUNCTION public.guard_device_external_io_binding() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- Releasing a reservation is legal only after the source was removed or remapped.
    IF TG_OP = 'DELETE' THEN
        IF EXISTS (
            SELECT FROM public.device_external_io s
            JOIN public.protocol_config p ON p.id = s.protocol_config_id
            WHERE s.device_id = OLD.device_id AND s.node_id = OLD.node_id
              AND p.config->'points' @> jsonb_build_array(jsonb_build_object(
                  'id', OLD.point_id, 'kind', OLD.kind, 'channel', OLD.channel))
        ) THEN
            RAISE EXCEPTION 'remove or remap the IO source before releasing its channel'
                USING ERRCODE = '23514';
        END IF;
        RETURN OLD;
    END IF;
    IF TG_OP = 'UPDATE' AND OLD IS DISTINCT FROM NEW THEN
        RAISE EXCEPTION 'change the IO source instead of moving a reservation' USING ERRCODE = '23514';
    END IF;
    IF NOT EXISTS (
        SELECT FROM public.device_external_io s
        JOIN public.protocol_config p ON p.id = s.protocol_config_id
        JOIN public.edge_node n ON n.id = s.node_id
        WHERE s.device_id = NEW.device_id AND s.node_id = NEW.node_id
          AND p.config->'points' @> jsonb_build_array(jsonb_build_object(
              'id', NEW.point_id, 'kind', NEW.kind, 'channel', NEW.channel))
          AND n.enrollment_status = 'approved' AND n.capability#>'{externalIo,supported}' = 'true'::jsonb
          AND EXISTS (
              SELECT FROM jsonb_array_elements(n.capability#>'{externalIo,channels}') c
              WHERE c->>'kind' = NEW.kind AND c->>'channel' = NEW.channel
                AND (NEW.kind <> 'DO' OR c->'controllable' = 'true'::jsonb)
          )
        FOR SHARE OF n
    ) THEN
        RAISE EXCEPTION 'external IO mapping must match its scheme and edge capabilities'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_device_external_io_binding
BEFORE INSERT OR UPDATE OR DELETE ON public.device_external_io_binding
FOR EACH ROW EXECUTE FUNCTION public.guard_device_external_io_binding();

CREATE FUNCTION public.guard_edge_io_control_ownership() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME = 'edge_task' THEN
        IF TG_OP = 'UPDATE' AND (
            NEW.status IN ('succeeded', 'failed') OR
            (OLD.task_type = 'io' AND OLD.status NOT IN ('succeeded', 'failed') AND
             OLD.node_id = NEW.node_id AND OLD.request->>'channel' = NEW.request->>'channel')
        ) THEN
            RETURN NEW;
        END IF;
    END IF;
    -- Bindings and node controls exclude each other; both sides check under the same lock.
    PERFORM pg_advisory_xact_lock()sql");
    sql.append(std::to_string(message::lock::kAcquisitionConfiguration));
    sql.append(R"sql();
    IF TG_TABLE_NAME = 'edge_task' THEN
        IF EXISTS (
            SELECT FROM public.device_external_io_binding
            WHERE node_id = NEW.node_id AND kind = 'DO' AND channel = NEW.request->>'channel'
        ) THEN
            RAISE EXCEPTION 'IO channel is assigned to a device' USING ERRCODE = '23514';
        END IF;
    ELSIF EXISTS (
        SELECT FROM public.edge_task
        WHERE node_id = NEW.node_id AND task_type = 'io' AND request->>'channel' = NEW.channel
          AND status NOT IN ('succeeded', 'failed')
    ) THEN
        RAISE EXCEPTION 'IO channel has an unfinished node control' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER guard_io_binding_control
BEFORE INSERT ON public.device_external_io_binding FOR EACH ROW WHEN (NEW.kind = 'DO')
EXECUTE FUNCTION public.guard_edge_io_control_ownership();

CREATE TRIGGER guard_node_io_control
BEFORE INSERT OR UPDATE OF task_type, node_id, request, status ON public.edge_task
FOR EACH ROW WHEN (NEW.task_type = 'io')
EXECUTE FUNCTION public.guard_edge_io_control_ownership();

-- Release stale channels first so a scheme can swap two channels in one edit.
CREATE FUNCTION public.refresh_external_io_bindings(scheme uuid, points jsonb, owner_id uuid)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM public.device_external_io_binding b
    USING public.device_external_io s
    WHERE s.protocol_config_id = scheme AND (owner_id IS NULL OR s.device_id = owner_id)
      AND b.device_id = s.device_id AND NOT (points @> jsonb_build_array(jsonb_build_object(
          'id', b.point_id, 'kind', b.kind, 'channel', b.channel)));

    INSERT INTO public.device_external_io_binding(device_id, point_id, node_id, kind, channel)
    SELECT s.device_id, p.id, s.node_id, p.kind, p.channel
    FROM public.device_external_io s
    CROSS JOIN jsonb_to_recordset(points) AS p(id uuid, kind text, channel text)
    WHERE s.protocol_config_id = scheme AND (owner_id IS NULL OR s.device_id = owner_id)
      AND NOT EXISTS (
          SELECT FROM public.device_external_io_binding b
          WHERE b.device_id = s.device_id AND b.point_id = p.id AND b.channel = p.channel AND b.kind = p.kind
      );
END;
$$;

CREATE FUNCTION public.refresh_device_external_io() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' OR OLD.protocol_config_id <> NEW.protocol_config_id THEN
        PERFORM public.refresh_external_io_bindings(NEW.protocol_config_id, p.config->'points', NEW.device_id)
        FROM public.protocol_config p WHERE p.id = NEW.protocol_config_id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER refresh_device_external_io
AFTER INSERT OR UPDATE OF protocol_config_id ON public.device_external_io
FOR EACH ROW EXECUTE FUNCTION public.refresh_device_external_io();

CREATE FUNCTION public.refresh_external_io_scheme() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    removed boolean;
    invalid boolean;
    remapped boolean;
BEGIN
    IF NOT EXISTS (SELECT FROM public.device_external_io WHERE protocol_config_id = NEW.id) THEN
        RETURN NULL;
    END IF;

    -- Compare the two point maps once, not once for every attached device.
    SELECT bool_or(current_point.id IS NULL),
           count(*) <> count(DISTINCT current_point.id) OR
               bool_or(current_point.kind IS NULL OR current_point.channel IS NULL),
           bool_or(previous.channel IS DISTINCT FROM current_point.channel)
    INTO removed, invalid, remapped
    FROM jsonb_to_recordset(OLD.config->'points') AS previous(id text, kind text, channel text)
    FULL JOIN jsonb_to_recordset(NEW.config->'points') AS current_point(id text, kind text, channel text)
      USING (id, kind);

    IF removed THEN
        RAISE EXCEPTION 'remove IO bindings before removing or changing their points'
            USING ERRCODE = '23514';
    END IF;
    IF invalid THEN
        RAISE EXCEPTION 'external IO points require unique identifiers, kinds and channels'
            USING ERRCODE = '23514';
    END IF;
    IF remapped THEN
        PERFORM public.refresh_external_io_bindings(NEW.id, NEW.config->'points', NULL);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER refresh_external_io_scheme
AFTER UPDATE OF config ON public.protocol_config
FOR EACH ROW WHEN (NEW.protocol = 'ExternalIO' AND NEW.config->'points' IS DISTINCT FROM OLD.config->'points')
EXECUTE FUNCTION public.refresh_external_io_scheme();
)sql");
}

} // namespace service::config::migrations::initial
