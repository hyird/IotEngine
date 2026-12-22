#pragma once

#include <string>

#include "service/common/database/advisory_lock.h"

namespace service::config::migrations::initial {

inline void appendAcquisitionEpoch(std::string& sql) {
    sql.append(R"sql(
-- Take the same transaction lock as the snapshot builder, before any row locks.
CREATE FUNCTION public.lock_acquisition_configuration() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock()sql");
    sql.append(std::to_string(message::lock::kAcquisitionConfiguration));
    sql.append(R"sql();
    RETURN NULL;
END;
$$;

CREATE FUNCTION public.advance_acquisition_epoch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME = 'protocol_config' THEN
        -- The primary model and the IO scheme have separate reverse indexes.
        INSERT INTO public.edge_acquisition_epoch AS current_epoch (node_id)
        SELECT l.edge_node_id
        FROM public.device d JOIN public.link l ON l.id = d.link_id
        WHERE d.protocol_config_id IN (OLD.id, NEW.id) AND l.edge_node_id IS NOT NULL
        UNION
        SELECT node_id FROM public.device_external_io WHERE protocol_config_id IN (OLD.id, NEW.id)
        ON CONFLICT (node_id) DO UPDATE SET epoch = current_epoch.epoch + 1;
    ELSIF TG_TABLE_NAME = 'device' THEN
        INSERT INTO public.edge_acquisition_epoch AS current_epoch (node_id)
        SELECT DISTINCT edge_node_id FROM public.link
        WHERE id IN (OLD.link_id, NEW.link_id) AND edge_node_id IS NOT NULL
        ON CONFLICT (node_id) DO UPDATE SET epoch = current_epoch.epoch + 1;
    ELSIF TG_TABLE_NAME = 'link' THEN
        INSERT INTO public.edge_acquisition_epoch AS current_epoch (node_id)
        SELECT id FROM public.edge_node WHERE id IN (OLD.edge_node_id, NEW.edge_node_id)
        ON CONFLICT (node_id) DO UPDATE SET epoch = current_epoch.epoch + 1;
    ELSE
        -- A cascaded delete must not recreate an epoch for a removed node.
        INSERT INTO public.edge_acquisition_epoch AS current_epoch (node_id)
        SELECT id FROM public.edge_node WHERE id IN (OLD.node_id, NEW.node_id)
        ON CONFLICT (node_id) DO UPDATE SET epoch = current_epoch.epoch + 1;
    END IF;
    RETURN NULL;
END;
$$;

-- Derive both triggers from one field list. Updates to timestamps, DTU status
-- or other runtime metadata must neither serialize writers nor invalidate frames.
DECLARE
    source record;
    fields text;
    before_values text;
    after_values text;
BEGIN
    FOR source IN SELECT * FROM (VALUES
        ('device', 'name link_id protocol_config_id protocol_params protocol_address status debug_enabled deleted_at'),
        ('link', 'name protocol endpoint execution edge_node_id status debug_enabled deleted_at'),
        ('protocol_config', 'protocol name config enabled deleted_at'),
        ('device_external_io', 'device_id link_id node_id protocol_config_id derived_config'),
        ('device_external_io_binding', 'device_id point_id node_id kind channel'),
        ('edge_dtu', 'node_id channel_id config wire_hex')
    ) AS sources(relation, columns) LOOP
        SELECT string_agg(quote_ident(field), ', '), string_agg(format('OLD.%I', field), ', '),
               string_agg(format('NEW.%I', field), ', ')
        INTO fields, before_values, after_values
        FROM unnest(string_to_array(source.columns, ' ')) AS names(field);

        EXECUTE format('CREATE TRIGGER lock_acquisition_configuration BEFORE INSERT OR DELETE OR UPDATE OF %s
            ON public.%I FOR EACH STATEMENT EXECUTE FUNCTION public.lock_acquisition_configuration()',
            fields, source.relation);
        EXECUTE format('CREATE TRIGGER advance_acquisition_epoch AFTER INSERT OR DELETE
            ON public.%I FOR EACH ROW EXECUTE FUNCTION public.advance_acquisition_epoch()', source.relation);
        EXECUTE format('CREATE TRIGGER advance_acquisition_epoch_update AFTER UPDATE OF %s ON public.%I
            FOR EACH ROW WHEN (ROW(%s) IS DISTINCT FROM ROW(%s)) EXECUTE FUNCTION public.advance_acquisition_epoch()',
            fields, source.relation, before_values, after_values);
    END LOOP;
END;
)sql");
}

} // namespace service::config::migrations::initial
