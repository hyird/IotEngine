#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kAlerts = R"sql(
CREATE TABLE public.alert_template (
    id uuid PRIMARY KEY,
    name varchar(128) NOT NULL,
    category varchar(64),
    description varchar(500),
    severity varchar(20) NOT NULL,
    conditions jsonb NOT NULL,
    logic varchar(8) NOT NULL DEFAULT 'and',
    silence_duration integer NOT NULL DEFAULT 300,
    recovery_condition varchar(32) NOT NULL DEFAULT 'reverse',
    recovery_wait_seconds integer NOT NULL DEFAULT 60,
    applicable_protocols jsonb NOT NULL DEFAULT '[]',
    protocol_config_id uuid REFERENCES public.protocol_config(id) ON DELETE SET NULL,
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (jsonb_typeof(applicable_protocols) = 'array'),
    CHECK (jsonb_typeof(conditions) = 'array'),
    CHECK (logic IN ('and', 'or')),
    CHECK (recovery_wait_seconds BETWEEN 0 AND 86400),
    CHECK (severity IN ('critical', 'warning', 'info')),
    CHECK (silence_duration BETWEEN 0 AND 86400)
);

CREATE INDEX idx_alert_template_category ON public.alert_template (category) WHERE deleted_at IS NULL;
CREATE UNIQUE INDEX idx_alert_template_name_active ON public.alert_template (name) WHERE deleted_at IS NULL;
CREATE INDEX ON public.alert_template (protocol_config_id) WHERE protocol_config_id IS NOT NULL;

CREATE TABLE public.alert_rule (
    id uuid PRIMARY KEY,
    name varchar(128) NOT NULL,
    device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE CASCADE,
    severity varchar(20) NOT NULL,
    conditions jsonb NOT NULL,
    logic varchar(8) NOT NULL DEFAULT 'and',
    silence_duration integer NOT NULL DEFAULT 300,
    recovery_condition varchar(32) NOT NULL DEFAULT 'reverse',
    recovery_wait_seconds integer NOT NULL DEFAULT 60,
    status public.status_enum NOT NULL DEFAULT 'enabled',
    remark varchar(500),
    created_by uuid NOT NULL REFERENCES public.sys_user(id) ON DELETE RESTRICT,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    CHECK (jsonb_typeof(conditions) = 'array'),
    CHECK (logic IN ('and', 'or')),
    CHECK (recovery_wait_seconds BETWEEN 0 AND 86400),
    CHECK (severity IN ('critical', 'warning', 'info')),
    CHECK (silence_duration BETWEEN 0 AND 86400)
);

CREATE INDEX idx_alert_rule_enabled_device ON public.alert_rule (device_id) WHERE deleted_at IS NULL AND status = 'enabled';
CREATE UNIQUE INDEX idx_alert_rule_name_device_active ON public.alert_rule (device_id, name) WHERE deleted_at IS NULL;
CREATE INDEX idx_alert_rule_status ON public.alert_rule (status) WHERE deleted_at IS NULL;

-- 每条启用的离线规则常驻一行。到点后按设备实际活动时间改期；已离线则触发告警并继续定期复核。
CREATE TABLE public.alert_deadline (
    rule_id uuid PRIMARY KEY REFERENCES public.alert_rule(id) ON DELETE CASCADE,
    due_at_ms bigint NOT NULL CHECK (due_at_ms > 0)
);

CREATE INDEX alert_deadline_due ON public.alert_deadline (due_at_ms, rule_id);

-- 规则或设备变更后立即复核一次；停用即撤销。
CREATE FUNCTION public.arm_alert_deadline() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    target uuid;
    changed_rule uuid;
BEGIN
    IF TG_TABLE_NAME = 'device' THEN
        target := NEW.id;
    ELSE
        target := NEW.device_id;
        changed_rule := NEW.id;
    END IF;
    DELETE FROM public.alert_deadline s USING public.alert_rule r
    WHERE s.rule_id = r.id AND r.device_id = target AND (changed_rule IS NULL OR r.id = changed_rule);
    INSERT INTO public.alert_deadline (rule_id, due_at_ms)
    SELECT r.id, floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint
    FROM public.alert_rule r JOIN public.device d ON d.id = r.device_id
    WHERE r.device_id = target AND (changed_rule IS NULL OR r.id = changed_rule)
      AND d.status = 'enabled' AND d.deleted_at IS NULL
      AND r.status = 'enabled' AND r.deleted_at IS NULL
      AND r.conditions @> '[{"type":"offline"}]' ORDER BY r.id;
    IF FOUND THEN
        PERFORM pg_notify('iot_changed', 'alert');
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER arm_alert_deadline AFTER INSERT OR UPDATE OF device_id, status, deleted_at, conditions, logic
    ON public.alert_rule FOR EACH ROW EXECUTE FUNCTION public.arm_alert_deadline();
CREATE TRIGGER arm_alert_deadline AFTER UPDATE OF status, deleted_at ON public.device FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status OR OLD.deleted_at IS DISTINCT FROM NEW.deleted_at)
    EXECUTE FUNCTION public.arm_alert_deadline();

CREATE TABLE public.alert_record (
    id uuid PRIMARY KEY,
    rule_id uuid REFERENCES public.alert_rule(id) ON DELETE SET NULL,
    device_id uuid NOT NULL REFERENCES public.device(id) ON DELETE CASCADE,
    severity varchar(20) NOT NULL,
    status varchar(20) NOT NULL,
    message text NOT NULL,
    detail jsonb NOT NULL DEFAULT '{}',
    triggered_at timestamptz NOT NULL,
    resolved_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    acknowledged_at timestamptz,
    acknowledged_by uuid REFERENCES public.sys_user(id) ON DELETE SET NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (jsonb_typeof(detail) = 'object'),
    CHECK (severity IN ('critical', 'warning', 'info')),
    CHECK (status IN ('active', 'acknowledged', 'resolved'))
);

CREATE INDEX alert_device_time ON public.alert_record (device_id, triggered_at DESC);
CREATE UNIQUE INDEX alert_unresolved_rule ON public.alert_record (rule_id)
    WHERE rule_id IS NOT NULL AND status IN ('active', 'acknowledged');
CREATE INDEX alert_resolved_time ON public.alert_record (resolved_at DESC) WHERE status = 'resolved';
CREATE INDEX alert_rule_time ON public.alert_record (rule_id, triggered_at DESC);
CREATE INDEX alert_status_time ON public.alert_record (status, triggered_at DESC);
CREATE INDEX alert_time ON public.alert_record (triggered_at DESC, id DESC);
CREATE INDEX alert_unresolved_summary ON public.alert_record (severity, device_id) WHERE status IN ('active', 'acknowledged');
)sql";

} // namespace service::config::migrations::initial
