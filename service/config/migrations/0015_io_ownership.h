#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kIoOwnership = R"sql(
DO $io_ownership$
BEGIN
-- 应用预检和触发器都走这里。先取得外键所需的节点锁，不能拿着通道锁等节点写入者。
CREATE FUNCTION public.iot_lock_io_output(owner_node uuid, output_channel text) RETURNS void
LANGUAGE plpgsql STRICT AS $$
BEGIN
    PERFORM 1 FROM public.edge_node WHERE id = owner_node FOR KEY SHARE;
    PERFORM pg_advisory_xact_lock(hashtextextended(owner_node::text || ':' || output_channel, 5282804697543808083));
END;
$$;

CREATE OR REPLACE FUNCTION public.guard_edge_io_control_ownership() RETURNS trigger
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
        PERFORM public.iot_lock_io_output(NEW.node_id, NEW.request->>'channel');
        IF EXISTS (
            SELECT FROM public.device_external_io_binding
            WHERE node_id = NEW.node_id AND kind = 'DO' AND channel = NEW.request->>'channel'
        ) THEN
            RAISE EXCEPTION 'IO channel is assigned to a device' USING ERRCODE = '23514';
        END IF;
    ELSE
        PERFORM public.iot_lock_io_output(NEW.node_id, NEW.channel);
        IF EXISTS (
            SELECT FROM public.edge_task
            WHERE node_id = NEW.node_id AND task_type = 'io' AND request->>'channel' = NEW.channel
              AND status NOT IN ('succeeded', 'failed')
        ) THEN
            RAISE EXCEPTION 'IO channel has an unfinished node control' USING ERRCODE = '23514';
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

-- 同一方案可跨节点，一次可重映射多个输出。触发器取锁顺序与写前校验一致。
CREATE OR REPLACE FUNCTION public.refresh_external_io_bindings(scheme uuid, points jsonb, owner_id uuid)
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
      )
    ORDER BY s.node_id, p.channel COLLATE "C", s.device_id;
END;
$$;

-- 排序只改 sort_order，不重建地址，否则会从已锁的设备反向等待正在重建 MQTT 地址的方案。
DROP TRIGGER device_channel_binding ON public.device;
CREATE TRIGGER device_channel_binding BEFORE INSERT ON public.device
FOR EACH ROW EXECUTE FUNCTION public.bind_device_channel();
CREATE TRIGGER device_channel_rebinding
BEFORE UPDATE OF link_id, protocol_config_id, protocol_params, protocol_address, deleted_at ON public.device
FOR EACH ROW WHEN (
    (OLD.link_id, OLD.protocol_config_id, OLD.protocol_address, OLD.deleted_at) IS DISTINCT FROM
    (NEW.link_id, NEW.protocol_config_id, NEW.protocol_address, NEW.deleted_at)
    OR OLD.protocol_params - 'sort_order' IS DISTINCT FROM NEW.protocol_params - 'sort_order'
) EXECUTE FUNCTION public.bind_device_channel();
END;
$io_ownership$;
)sql";

} // namespace service::config::migrations
