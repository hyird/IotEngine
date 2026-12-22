#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::edge::persistence {

// Compare (revision, generation) as decimal strings: Lua loses precision above
// 2^53. The transaction can be overtaken after commit and before this script.
inline constexpr std::string_view kReplaceQueueScript = R"lua(
local incoming, event, generation = ARGV[1], ARGV[2], ARGV[3]
local function newer(a, b)
    return #a > #b or (#a == #b and a > b)
end
local function valid(value)
    return value == '0' or value:match('^[1-9]%d*$')
end
if #ARGV < 5 or #ARGV > 517 or not incoming:match('^[1-9]%d*$') or #event ~= 36
   or not valid(generation) then return redis.error_reply('invalid edge configuration') end
local current = redis.call('GET', KEYS[2]) or ''
if not current:match('^[1-9]%d*$') then current = '' end
if newer(current, incoming) then return -1 end
local delivered = redis.call('GET', KEYS[3])
local previous = redis.call('GET', KEYS[4]) or '0'
if not valid(previous) then return redis.error_reply('invalid edge configuration generation') end
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'list' then return redis.error_reply('invalid edge configuration queue') end
if current == incoming then
    if newer(previous, generation) then return -1 end
    if previous == generation or delivered == event then return redis.call('LLEN', KEYS[1]) end
end
redis.call('DEL', KEYS[1])
local count = redis.call('RPUSH', KEYS[1], unpack(ARGV, 4))
redis.call('EXPIRE', KEYS[1], 604800)
redis.call('SETEX', KEYS[2], 604800, incoming)
redis.call('SETEX', KEYS[3], 604800, event)
redis.call('SETEX', KEYS[4], 604800, generation)
return count
)lua";

RUVIA_DB_ENTITY(
    EdgeConfigRevisionEntity,
    "edge_config_revision",
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(revision, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .primary_key_ = true }),
    RUVIA_DB_COLUMN(sha256, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }),
    RUVIA_DB_COLUMN(item_count, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer }),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20, .default_expression_ = ruvia::fixed_string{ "'pending'::character varying" } }),
    RUVIA_DB_COLUMN(message, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 256, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(completed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(empty_snapshot, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .nullable_ = true }),
    RUVIA_DB_COLUMN(delivery_generation, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .default_expression_ = ruvia::fixed_string{ "0" } })
);

RUVIA_DB_ENTITY(EdgeAcquisitionSnapshotEntity, "edge_acquisition_snapshot", RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(revision, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_PROJECTION(
    DesiredConfiguration,
    RUVIA_DB_COLUMN(desired_revision, std::uint64_t),
    RUVIA_DB_COLUMN(state, std::string),
    RUVIA_DB_COLUMN(message, std::string),
    RUVIA_DB_COLUMN(stale_snapshot, bool),
    RUVIA_DB_COLUMN(has_snapshot, bool),
    RUVIA_DB_COLUMN(delivery_generation, std::int64_t, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(active_revision, std::uint64_t)
);

} // namespace service::edge::persistence
