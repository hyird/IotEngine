#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kLive = R"sql(
-- 参数为主题和归属实体列；归属变化时两边都刷新，没有归属则刷新整个主题。
-- 同一事务内相同的通知由 PostgreSQL 合并。
CREATE FUNCTION public.publish_query_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    owner text;
    previous text;
BEGIN
    IF TG_OP = 'UPDATE' AND NEW IS NOT DISTINCT FROM OLD THEN RETURN NULL; END IF;
    IF TG_NARGS > 1 AND TG_OP <> 'DELETE' THEN
        EXECUTE format('SELECT ($1).%I::text', TG_ARGV[1]) INTO owner USING NEW;
    END IF;
    IF TG_NARGS > 1 AND TG_OP <> 'INSERT' THEN
        EXECUTE format('SELECT ($1).%I::text', TG_ARGV[1]) INTO previous USING OLD;
    END IF;
    PERFORM public.notify_query_change(TG_ARGV[0], ARRAY[owner, previous]);
    RETURN NULL;
END;
$$;

-- 第四列限定哪些列的更新影响页面，空表示全部。
DECLARE
    source record;
BEGIN
    FOR source IN SELECT * FROM (VALUES
        ('alert_record', 'alert', 'id', NULL),
        ('alert_rule', 'alert-rule', 'id', NULL),
        ('alert_template', 'alert-rule', NULL, NULL),
        ('command_operation', 'command', 'id', 'status, reason, actual_values, completed_at'),
        ('data_sync_rule', 'sync', 'id', 'source_device_id, source_point_id, target_device_id, target_point_id, expression, deadband, lower_limit, upper_limit, status, deleted_at'),
        ('device', 'device', 'id', NULL),
        ('device_external_io_binding', 'edge-io', 'node_id', NULL),
        ('device_group', 'device-group', 'id', NULL),
        ('edge_config_revision', 'edge', 'node_id', NULL),
        ('edge_dtu', 'edge-dtu', 'node_id', NULL),
        ('edge_firmware', 'edge', NULL, NULL),
        ('edge_node_group', 'edge-group', 'id', NULL),
        ('edge_node_resource', 'edge', 'node_id', NULL),
        ('gb28181_channel', 'gb28181', 'device_id', NULL),
        ('gb28181_device', 'gb28181', 'id', NULL),
        ('gb28181_stream', 'gb28181', NULL, NULL),
        ('link', 'link', 'id', NULL),
        ('open_access_key', 'auth', NULL, 'name, access_key_prefix, access_key_hash, status, scopes, expires_at, remark, deleted_at'),
        ('open_access_key_device', 'auth', NULL, NULL),
        ('open_access_log', 'access', NULL, NULL),
        ('open_delivery_target', 'access', NULL, NULL),
        ('protocol_config', 'protocol', 'id', NULL),
        ('sys_department', 'auth', NULL, NULL),
        ('sys_resource_grant', 'auth', NULL, NULL),
        ('sys_role', 'auth', NULL, NULL),
        ('sys_user', 'auth', NULL, 'status, department_id, token_version, deleted_at, nickname, username, email, phone'),
        ('sys_user_role', 'auth', NULL, NULL),
        ('vpn_network', 'vpn', 'id', NULL),
        ('vpn_peer', 'vpn', 'network_id', NULL),
        ('vpn_route', 'vpn', 'network_id', NULL)
    ) AS sources(relation, topic, owner, columns) LOOP
        EXECUTE format('CREATE TRIGGER live AFTER INSERT OR DELETE OR UPDATE %s ON public.%I
            FOR EACH ROW EXECUTE FUNCTION public.publish_query_change(%s)',
            'OF ' || source.columns, source.relation, concat_ws(', ', quote_literal(source.topic), quote_literal(source.owner)));
    END LOOP;
END;

CREATE TRIGGER live_io AFTER INSERT OR UPDATE ON public.edge_task FOR EACH ROW
    WHEN (NEW.task_type = 'io') EXECUTE FUNCTION public.publish_query_change('edge-io', 'node_id');
CREATE TRIGGER live AFTER INSERT OR UPDATE ON public.edge_task FOR EACH ROW
    WHEN (NEW.task_type <> 'io') EXECUTE FUNCTION public.publish_query_change('edge', 'node_id');

-- 重连只改变 capability.reportEpoch，不刷新页面；逐列比较以免每次心跳都序列化整行。
CREATE TRIGGER live AFTER INSERT OR DELETE ON public.edge_node
    FOR EACH ROW EXECUTE FUNCTION public.publish_query_change('edge', 'id');
CREATE TRIGGER live_update AFTER UPDATE ON public.edge_node FOR EACH ROW
    WHEN (ROW(NEW.platform_id, NEW.imei, NEW.name, NEW.model, NEW.software_version, NEW.hostname,
              NEW.architecture, NEW.openwrt_release, NEW.enrollment_status, NEW.last_seen_at, NEW.approved_by,
              NEW.approved_at, NEW.updated_at, NEW.status, NEW.mobile, NEW.group_id, NEW.sort_order,
              NEW.capability - 'reportEpoch')
        IS DISTINCT FROM
          ROW(OLD.platform_id, OLD.imei, OLD.name, OLD.model, OLD.software_version, OLD.hostname,
              OLD.architecture, OLD.openwrt_release, OLD.enrollment_status, OLD.last_seen_at, OLD.approved_by,
              OLD.approved_at, OLD.updated_at, OLD.status, OLD.mobile, OLD.group_id, OLD.sort_order,
              OLD.capability - 'reportEpoch'))
    EXECUTE FUNCTION public.publish_query_change('edge', 'id');
CREATE TRIGGER live_name AFTER UPDATE OF name ON public.edge_node FOR EACH ROW
    WHEN (NEW.name IS DISTINCT FROM OLD.name) EXECUTE FUNCTION public.publish_query_change('link');
)sql";

} // namespace service::config::migrations::initial
