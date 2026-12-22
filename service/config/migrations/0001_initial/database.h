#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kDatabase = R"sql(
CREATE EXTENSION IF NOT EXISTS timescaledb WITH SCHEMA public;
EXECUTE format('ALTER DATABASE %I SET timezone TO %L', current_database(), 'UTC');

CREATE TYPE public.status_enum AS ENUM ('enabled', 'disabled');

CREATE FUNCTION public.iot_utc_timestamp(value timestamptz) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT to_char(value AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"')
$$;
)sql";

} // namespace service::config::migrations::initial
