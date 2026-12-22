#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kBindings = R"sql(
CREATE FUNCTION public.bind_device_channel() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    channel record;
    identity_value jsonb;
    target text;
    registration text;
BEGIN
    -- Archived devices retain their last address. Restoring one binds it afresh.
    IF TG_OP = 'UPDATE' AND NEW.deleted_at IS NOT NULL THEN
        RETURN NEW;
    END IF;

    SELECT l.protocol, l.execution, l.endpoint->>'transport' AS transport,
           l.deleted_at, p.protocol AS model_protocol, p.deleted_at AS model_deleted_at,
           CASE WHEN p.protocol = 'MQTT' THEN p.config->>'identityProperty' END AS identity_property
    INTO STRICT channel
    FROM public.link l
    JOIN public.protocol_config p ON p.id = NEW.protocol_config_id
    WHERE l.id = NEW.link_id
    FOR SHARE;

    IF NEW.deleted_at IS NULL AND channel.deleted_at IS NOT NULL THEN
        RAISE EXCEPTION 'Cannot bind a deleted channel' USING ERRCODE = '23514';
    END IF;
    IF NEW.deleted_at IS NULL AND channel.model_deleted_at IS NOT NULL THEN
        RAISE EXCEPTION 'Cannot bind a deleted model' USING ERRCODE = '23514';
    END IF;
    IF channel.protocol <> channel.model_protocol THEN
        RAISE EXCEPTION 'Channel and model protocols differ' USING ERRCODE = '23514';
    END IF;

    IF channel.execution = 'edge' THEN
        NEW.protocol_params := jsonb_set(NEW.protocol_params, '{registration}', '{"mode":"OFF"}');
        IF channel.protocol = 'Modbus' THEN
            NEW.protocol_params := jsonb_set(NEW.protocol_params, '{modbus_mode}',
                to_jsonb(CASE WHEN channel.transport = 'serial' THEN 'RTU' ELSE 'TCP' END));
        END IF;
    END IF;

    target := coalesce(NEW.protocol_params->>'target_id', '');
    IF channel.protocol = 'SL651' THEN
        NEW.protocol_address := NEW.protocol_params->>'device_code';
    ELSIF channel.protocol = 'MQTT' THEN
        identity_value := NEW.protocol_params->'parameters'->channel.identity_property;
        IF NEW.deleted_at IS NULL AND
           (jsonb_typeof(identity_value) IS DISTINCT FROM 'string' OR identity_value = '""'::jsonb) THEN
            RAISE EXCEPTION 'MQTT device identifier property is required' USING ERRCODE = '23514';
        END IF;
        NEW.protocol_address := jsonb_build_array(target, identity_value)::text;
    ELSE
        registration := CASE upper(coalesce(NEW.protocol_params#>>'{registration,mode}', 'OFF'))
            WHEN 'OFF' THEN ''
            WHEN 'HEX' THEN 'HEX:' || upper(regexp_replace(
                coalesce(NEW.protocol_params#>>'{registration,content}', ''), '\s', '', 'g'))
            ELSE 'ASCII:' || coalesce(NEW.protocol_params#>>'{registration,content}', '')
        END;
        NEW.protocol_address := CASE channel.protocol
            WHEN 'DLT645' THEN jsonb_build_array(target, registration, NEW.protocol_params->>'device_code')::text
            WHEN 'Modbus' THEN jsonb_build_array(target, registration,
                coalesce((NEW.protocol_params->>'slave_id')::integer, 1))::text
            ELSE jsonb_build_array(target, registration)::text
        END;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER device_channel_binding
BEFORE INSERT OR UPDATE OF link_id, protocol_config_id, protocol_params, protocol_address, deleted_at
ON public.device FOR EACH ROW EXECUTE FUNCTION public.bind_device_channel();

CREATE FUNCTION public.protect_channel_binding() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME = 'link' THEN
        IF EXISTS (SELECT FROM public.device WHERE link_id = OLD.id AND deleted_at IS NULL) THEN
            RAISE EXCEPTION 'Move or remove bound devices before changing channel identity'
                USING ERRCODE = '23514';
        END IF;
    ELSIF EXISTS (SELECT FROM public.device WHERE protocol_config_id = OLD.id AND deleted_at IS NULL) THEN
        RAISE EXCEPTION 'Move or remove bound devices before changing model identity'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER channel_binding_guard
BEFORE UPDATE OF protocol, execution, edge_node_id, deleted_at, endpoint ON public.link
FOR EACH ROW WHEN (
    (NEW.protocol, NEW.execution, NEW.edge_node_id, NEW.deleted_at,
     NEW.endpoint->>'transport', NEW.endpoint->>'mode') IS DISTINCT FROM
    (OLD.protocol, OLD.execution, OLD.edge_node_id, OLD.deleted_at,
     OLD.endpoint->>'transport', OLD.endpoint->>'mode')
) EXECUTE FUNCTION public.protect_channel_binding();

CREATE TRIGGER model_binding_guard
BEFORE UPDATE OF protocol, deleted_at ON public.protocol_config
FOR EACH ROW WHEN (NEW.protocol <> OLD.protocol OR (OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL))
EXECUTE FUNCTION public.protect_channel_binding();

CREATE FUNCTION public.refresh_mqtt_device_identity() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- The device trigger owns validation and address encoding, including on model edits.
    UPDATE public.device SET protocol_address = DEFAULT
    WHERE protocol_config_id = NEW.id AND deleted_at IS NULL
      AND protocol_params->'parameters'->(OLD.config->>'identityProperty')
          IS DISTINCT FROM protocol_params->'parameters'->(NEW.config->>'identityProperty');
    RETURN NULL;
END;
$$;

CREATE TRIGGER refresh_mqtt_device_identity
AFTER UPDATE OF config ON public.protocol_config
FOR EACH ROW WHEN (NEW.protocol = 'MQTT' AND
    NEW.config->>'identityProperty' IS DISTINCT FROM OLD.config->>'identityProperty')
EXECUTE FUNCTION public.refresh_mqtt_device_identity();
)sql";

} // namespace service::config::migrations::initial
