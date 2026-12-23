#pragma once

#include <string>

#include "service/common/live/live.message.h"

namespace service::config::migrations::initial {

inline void appendLive(std::string& sql) {
    const auto maximumIds = std::to_string(message::live::kMaximumIds);
    sql.append(R"sql(
-- Statement-level invalidation: one dirty row per affected owner. A move must
-- invalidate the old owner as well; oversized batches refresh the whole topic.
CREATE FUNCTION public.publish_query_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    ids text[];
    owners text;
BEGIN
    IF TG_ARGV[1] IS NULL THEN
        IF NOT EXISTS (SELECT FROM changed_rows) THEN RETURN NULL; END IF;
        ids := ARRAY[''];
    ELSE
        owners := format('SELECT %I::text AS id FROM changed_rows', TG_ARGV[1]);
        IF TG_OP = 'UPDATE' AND TG_TABLE_NAME = 'command_operation' THEN
            owners := 'SELECT n.id::text FROM changed_rows n LEFT JOIN previous_rows o USING (id)
                WHERE ROW(n.status,n.reason,n.actual_values,n.completed_at,n.device_id,n.device_code,n.protocol,n.created_at)
                IS DISTINCT FROM ROW(o.status,o.reason,o.actual_values,o.completed_at,o.device_id,o.device_code,o.protocol,o.created_at)';
        ELSIF TG_OP = 'UPDATE' AND TG_ARGV[1] <> 'id' THEN
            owners := owners || format(' UNION ALL SELECT %I::text FROM previous_rows', TG_ARGV[1]);
        END IF;
        EXECUTE format('SELECT array_agg(id) FROM (SELECT DISTINCT id FROM (%s) AS owners LIMIT )sql");
    sql.append(maximumIds);
    sql.append(R"sql( + 1) AS batch', owners)
            INTO ids;
        IF ids IS NULL THEN RETURN NULL; END IF;
        IF cardinality(ids) > )sql");
    sql.append(maximumIds);
    sql.append(R"sql( OR array_position(ids, NULL) IS NOT NULL THEN
            ids := ARRAY[''];
        END IF;
    END IF;
    PERFORM public.enqueue_query_change(TG_ARGV[0], ids, TG_OP);
    RETURN NULL;
END;
$$;

CREATE FUNCTION public.publish_edge_task_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM public.enqueue_query_change(topic, array_agg(node_id::text), TG_OP)
    FROM (SELECT CASE WHEN task_type = 'io' THEN ')sql");
    sql.append(message::live::topic::kEdgeIo);
    sql.append(R"sql(' ELSE 'edge' END AS topic, node_id FROM changed_rows) AS changes
    GROUP BY topic ORDER BY topic;
    RETURN NULL;
END;
$$;

-- PostgreSQL requires a separate transition table trigger per operation.
DECLARE
    source record;
    operation text;
    transition text;
    callback text;
BEGIN
    FOR source IN SELECT * FROM (VALUES
        ('alert_rule', 'alert-rule', 'id'),
        ('alert_template', 'alert-rule', NULL),
        ('command_operation', 'command', 'id'),
        ('device', 'device', 'id'),
        ('device_group', 'device-group', 'id'),
        ('device_external_io_binding', ')sql");
    sql.append(message::live::topic::kEdgeIo);
    sql.append(R"sql(', 'node_id'),
        ('edge_config_revision', 'edge', 'node_id'),
        ('edge_firmware', 'edge', NULL),
        ('edge_node', 'edge', 'id'),
        ('edge_node_group', 'edge-group', 'id'),
        ('edge_node_resource', 'edge', 'node_id'),
        ('edge_task', NULL, NULL),
        ('gb28181_channel', 'gb28181', 'device_id'),
        ('gb28181_device', 'gb28181', 'id'),
        ('gb28181_stream', 'gb28181', NULL),
        ('link', 'link', 'id'),
        ('open_access_key', 'auth', NULL),
        ('open_access_key_device', 'auth', NULL),
        ('open_access_log', 'access', NULL),
        ('alert_record', 'alert', 'id'),
        ('open_delivery_target', 'access', NULL),
        ('protocol_config', 'protocol', 'id'),
        ('sys_department', 'auth', NULL),
        ('sys_resource_grant', 'auth', NULL),
        ('sys_role', 'auth', NULL),
        ('sys_user', 'auth', NULL),
        ('sys_user_role', 'auth', NULL),
        ('vpn_network', 'vpn', 'id'),
        ('vpn_peer', 'vpn', 'network_id'),
        ('vpn_route', 'vpn', 'network_id')
    ) AS sources(relation, topic, owner_column) LOOP
        callback := CASE
            WHEN source.relation = 'edge_task' THEN 'publish_edge_task_change()'
            WHEN source.owner_column IS NULL THEN format('publish_query_change(%L)', source.topic)
            ELSE format('publish_query_change(%L, %L)', source.topic, source.owner_column)
        END;
        FOREACH operation IN ARRAY ARRAY['INSERT', 'UPDATE', 'DELETE'] LOOP
            CONTINUE WHEN operation = 'UPDATE' AND source.relation IN ('edge_node', 'sys_user', 'open_access_key');
            transition := CASE
                WHEN operation = 'DELETE' THEN 'OLD TABLE AS changed_rows'
                WHEN operation = 'UPDATE' AND (source.owner_column <> 'id' OR source.relation = 'command_operation')
                    THEN 'OLD TABLE AS previous_rows NEW TABLE AS changed_rows'
                ELSE 'NEW TABLE AS changed_rows'
            END;
            EXECUTE format('CREATE TRIGGER %I AFTER %s ON public.%I REFERENCING %s
                FOR EACH STATEMENT EXECUTE FUNCTION public.%s',
                'live_' || source.relation || '_' || lower(operation), operation, source.relation, transition, callback);
        END LOOP;
    END LOOP;
END;

CREATE FUNCTION public.publish_auth_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM public.enqueue_query_change('auth', ARRAY[''], TG_OP);
    RETURN NULL;
END;
$$;

CREATE TRIGGER live_sys_user_update AFTER UPDATE ON public.sys_user FOR EACH ROW
    WHEN (ROW(OLD.status, OLD.department_id, OLD.token_version, OLD.deleted_at, OLD.nickname, OLD.username, OLD.email, OLD.phone)
        IS DISTINCT FROM ROW(NEW.status, NEW.department_id, NEW.token_version, NEW.deleted_at, NEW.nickname, NEW.username, NEW.email, NEW.phone))
    EXECUTE FUNCTION public.publish_auth_change();

-- Usage alone changes the audit feed, not authorization. Acquiring both dirty
-- rows here would invert the lock order of webhook creation and grant writes.
CREATE TRIGGER live_open_access_key_update AFTER UPDATE ON public.open_access_key FOR EACH ROW
    WHEN (ROW(OLD.id, OLD.name, OLD.access_key_prefix, OLD.access_key_hash, OLD.status, OLD.scopes, OLD.expires_at,
              OLD.remark, OLD.created_by, OLD.created_at, OLD.updated_at, OLD.deleted_at)
        IS DISTINCT FROM ROW(NEW.id, NEW.name, NEW.access_key_prefix, NEW.access_key_hash, NEW.status, NEW.scopes, NEW.expires_at,
              NEW.remark, NEW.created_by, NEW.created_at, NEW.updated_at, NEW.deleted_at))
    EXECUTE FUNCTION public.publish_auth_change();

CREATE FUNCTION public.publish_edge_update() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    cursors constant text[] := ARRAY['reportReceivedAtMs', 'reportEpoch', 'reportSequence'];
BEGIN
    IF NEW.name IS DISTINCT FROM OLD.name THEN
        PERFORM public.enqueue_query_change('link', ARRAY[''], TG_OP);
    END IF;
    -- Ignore cursor-only updates without serializing two complete node rows.
    IF ROW(NEW.id, NEW.platform_id, NEW.imei, NEW.name, NEW.model, NEW.software_version, NEW.hostname,
           NEW.architecture, NEW.openwrt_release, NEW.enrollment_status, NEW.last_seen_at, NEW.approved_by,
           NEW.approved_at, NEW.created_at, NEW.updated_at, NEW.status, NEW.mobile, NEW.group_id, NEW.sort_order)
       IS DISTINCT FROM
       ROW(OLD.id, OLD.platform_id, OLD.imei, OLD.name, OLD.model, OLD.software_version, OLD.hostname,
           OLD.architecture, OLD.openwrt_release, OLD.enrollment_status, OLD.last_seen_at, OLD.approved_by,
           OLD.approved_at, OLD.created_at, OLD.updated_at, OLD.status, OLD.mobile, OLD.group_id, OLD.sort_order)
       OR NEW.capability - cursors IS DISTINCT FROM OLD.capability - cursors THEN
        PERFORM public.enqueue_query_change('edge', ARRAY[NEW.id::text], TG_OP);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER live_edge_node_update AFTER UPDATE ON public.edge_node
    FOR EACH ROW EXECUTE FUNCTION public.publish_edge_update();

CREATE FUNCTION public.publish_edge_dtu_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN RETURN NULL; END IF;
    PERFORM public.enqueue_query_change('edge-dtu', ARRAY[coalesce(NEW.node_id, OLD.node_id)::text], TG_OP);
    RETURN NULL;
END;
$$;

CREATE TRIGGER live_edge_dtu AFTER INSERT OR DELETE OR UPDATE ON public.edge_dtu
    FOR EACH ROW EXECUTE FUNCTION public.publish_edge_dtu_change();
)sql");
}

} // namespace service::config::migrations::initial
