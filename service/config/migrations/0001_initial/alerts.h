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

CREATE TABLE public.alert_state (
    rule_id uuid PRIMARY KEY REFERENCES public.alert_rule(id) ON DELETE CASCADE,
    matched boolean NOT NULL DEFAULT false,
    recovery_started_at timestamptz,
    next_offline_at_ms bigint CHECK (next_offline_at_ms > 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX alert_offline_due ON public.alert_state (next_offline_at_ms, rule_id)
    WHERE next_offline_at_ms IS NOT NULL;

-- A pending check is not pushed back by every report. Only a new or earlier
-- deadline must interrupt the coordinator's sleep; it rechecks the latest
-- activity under the rule-state lock before deciding whether to fire.
CREATE FUNCTION public.wake_alert_deadline() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('iot_outbox_changed', 'alert');
    RETURN NULL;
END;
$$;

CREATE TRIGGER wake_alert_insert AFTER INSERT ON public.alert_state FOR EACH ROW
    WHEN (NEW.next_offline_at_ms IS NOT NULL) EXECUTE FUNCTION public.wake_alert_deadline();
CREATE TRIGGER wake_alert_update AFTER UPDATE OF next_offline_at_ms ON public.alert_state FOR EACH ROW
    WHEN (NEW.next_offline_at_ms IS NOT NULL AND
          (OLD.next_offline_at_ms IS NULL OR NEW.next_offline_at_ms < OLD.next_offline_at_ms))
    EXECUTE FUNCTION public.wake_alert_deadline();

-- The ingestion watermark survives a gap. Only a device restart or the first
-- enabled rule on the device breaks rate-of-change continuity.
CREATE FUNCTION public.reset_alert_baseline() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    target uuid;
BEGIN
    IF TG_TABLE_NAME = 'device' THEN
        target := NEW.id;
    ELSE
        target := NEW.device_id;
        IF EXISTS (SELECT FROM public.alert_rule
                   WHERE device_id = target AND deleted_at IS NULL AND status = 'enabled') THEN
            RETURN NEW;
        END IF;
    END IF;
    UPDATE public.telemetry_state
       SET alert_observed_at_ms = 0, alert_message_id = NULL,
           alert_data = '{}', alert_previous_data = '{}', alert_activity_at_ms = 0
     WHERE device_id = target AND (alert_message_id IS NOT NULL OR alert_activity_at_ms <> 0);
    RETURN NEW;
END;
$$;
CREATE TRIGGER reset_alert_baseline BEFORE INSERT OR UPDATE OF device_id, status, deleted_at
    ON public.alert_rule FOR EACH ROW
    WHEN (NEW.deleted_at IS NULL AND NEW.status = 'enabled')
    EXECUTE FUNCTION public.reset_alert_baseline();
CREATE TRIGGER reset_alert_baseline BEFORE UPDATE OF status, deleted_at
    ON public.device FOR EACH ROW
    WHEN ((OLD.deleted_at IS NOT NULL OR OLD.status <> 'enabled')
          AND NEW.deleted_at IS NULL AND NEW.status = 'enabled')
    EXECUTE FUNCTION public.reset_alert_baseline();

-- One immediate check reconciles a configuration change. Non-offline rules
-- have no scheduled work. An inactive device is disarmed until reactivation.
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
    UPDATE public.alert_state s SET next_offline_at_ms = NULL
    FROM public.alert_rule r WHERE s.rule_id = r.id AND r.device_id = target
        AND (changed_rule IS NULL OR r.id = changed_rule) AND s.next_offline_at_ms IS NOT NULL;
    IF NEW.deleted_at IS NULL AND NEW.status = 'enabled' THEN
        INSERT INTO public.alert_state (rule_id, next_offline_at_ms)
        SELECT r.id, floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint
        FROM public.alert_rule r JOIN public.device d ON d.id = r.device_id
        WHERE r.device_id = target AND (changed_rule IS NULL OR r.id = changed_rule)
          AND d.status = 'enabled' AND d.deleted_at IS NULL
          AND r.status = 'enabled' AND r.deleted_at IS NULL
          AND r.conditions @> '[{"type":"offline"}]' ORDER BY r.id
        ON CONFLICT (rule_id) DO UPDATE SET next_offline_at_ms = EXCLUDED.next_offline_at_ms;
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
