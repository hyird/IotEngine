#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kDatabase = R"sql(
-- Only the migrator's own table and extension-owned objects may precede installation.
IF EXISTS (
    SELECT FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'public' AND c.relkind IN ('r','p','v','m','f','S')
      AND c.relname <> 'sys_schema_migrations'
      AND NOT EXISTS (SELECT FROM pg_depend d
          WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')
) THEN
    RAISE EXCEPTION 'IotEngine requires an empty database or its installed baseline' USING ERRCODE = 'IE001';
END IF;
CREATE EXTENSION IF NOT EXISTS timescaledb WITH SCHEMA public;
EXECUTE format('ALTER DATABASE %I SET timezone TO %L', current_database(), 'UTC');

CREATE TYPE public.status_enum AS ENUM ('enabled', 'disabled');

CREATE FUNCTION public.iot_utc_timestamp(value timestamptz) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT to_char(value AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
$$;
)sql";

} // namespace service::config::migrations::initial
