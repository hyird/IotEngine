#pragma once

#include <string_view>

namespace service::config::migrations::initial {

inline constexpr std::string_view kGb28181 = R"sql(
CREATE TABLE public.gb28181_device (
    id varchar(128) PRIMARY KEY,
    name varchar(255) NOT NULL DEFAULT '',
    manufacturer varchar(255) NOT NULL DEFAULT '',
    remote_address varchar(255) NOT NULL DEFAULT '',
    registration_source varchar(32) NOT NULL DEFAULT 'sip',
    online boolean NOT NULL DEFAULT false,
    last_seen_at timestamptz NOT NULL,
    mapped_device_id uuid REFERENCES public.device(id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    custom_name varchar(255),
    projection_cursor numeric(40,0) NOT NULL DEFAULT 0,
    CHECK (projection_cursor >= 0)
);

CREATE INDEX idx_gb28181_device_mapped ON public.gb28181_device (mapped_device_id) WHERE mapped_device_id IS NOT NULL;
CREATE INDEX idx_gb28181_device_online ON public.gb28181_device (online, last_seen_at DESC);

CREATE TABLE public.gb28181_channel (
    device_id varchar(128) NOT NULL REFERENCES public.gb28181_device(id) ON DELETE CASCADE,
    id varchar(128) NOT NULL,
    name varchar(255) NOT NULL DEFAULT '',
    manufacturer varchar(255) NOT NULL DEFAULT '',
    online boolean NOT NULL DEFAULT false,
    ptz_type integer NOT NULL DEFAULT -1,
    updated_at timestamptz NOT NULL DEFAULT now(),
    custom_name varchar(255),
    PRIMARY KEY (device_id, id)
);

CREATE INDEX idx_gb28181_channel_online ON public.gb28181_channel (device_id, online);

CREATE TABLE public.gb28181_stream (
    app varchar(128) NOT NULL,
    stream varchar(255) NOT NULL,
    schema varchar(32) NOT NULL,
    online boolean NOT NULL DEFAULT false,
    reader_count integer NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    projection_cursor numeric(40,0) NOT NULL DEFAULT 0,
    PRIMARY KEY (app, stream, schema),
    CHECK (reader_count >= 0),
    CHECK (projection_cursor >= 0)
);

CREATE INDEX idx_gb28181_stream_online ON public.gb28181_stream (online, updated_at DESC);

CREATE TABLE public.gb28181_owner_fence (
    identity text PRIMARY KEY,
    ticket uuid NOT NULL
);
)sql";

} // namespace service::config::migrations::initial
