#pragma once

#include <string_view>

namespace service::config::migrations {

inline constexpr std::string_view kPolicyRecovery = R"sql(
DO $policy_recovery$
BEGIN
    -- 旧版允许活动记录留在原设备上，导致改绑后的规则永远无法触发。
    -- 保留告警、确认信息和实际设备身份；历史规则名从原触发消息恢复。
    WITH resolved AS (
        UPDATE public.alert_record a
           SET status = 'resolved', resolved_at = now(), updated_at = now()
          FROM public.alert_rule r
         WHERE a.rule_id = r.id AND a.device_id <> r.device_id
           AND a.status IN ('active', 'acknowledged')
        RETURNING a.id, a.rule_id, a.device_id, a.severity, a.detail, a.message
    )
    INSERT INTO public.outbox_event (id, event_type, aggregate_type, aggregate_id, action, schema_version, payload)
    SELECT gen_random_uuid(), 'device.alert.resolved', 'alert', a.device_id::text, 'resolved', 1,
           jsonb_build_object('device_code', coalesce(d.protocol_params->>'device_code', ''),
               'data', jsonb_build_object('alert', jsonb_build_object(
                   'id', a.id, 'ruleId', a.rule_id, 'ruleName', regexp_replace(a.message, ' 触发告警$', ''),
                   'severity', a.severity, 'status', 'resolved'), 'values', a.detail))
      FROM resolved a JOIN public.device d ON d.id = a.device_id;

    -- 仅移除不再属于该设备和该规则版本的恢复键，保留有效兄弟规则的帧和值。
    WITH obsolete AS (
        SELECT s.device_id, array_agg(e.key) AS keys
          FROM public.telemetry_state s CROSS JOIN LATERAL jsonb_each(s.sync_sources) e
         WHERE s.sync_sources IS NOT NULL AND NOT EXISTS (
             SELECT FROM public.data_sync_rule r
              WHERE r.source_device_id = s.device_id AND r.id::text = e.key
                AND r.status = 'enabled' AND r.deleted_at IS NULL
                AND r.updated_at = (e.value->>'revision')::timestamptz
         )
         GROUP BY s.device_id
    )
    UPDATE public.telemetry_state s SET sync_sources = nullif(s.sync_sources - o.keys, '{}'::jsonb)
      FROM obsolete o WHERE s.device_id = o.device_id;
END;
$policy_recovery$;
)sql";

} // namespace service::config::migrations
