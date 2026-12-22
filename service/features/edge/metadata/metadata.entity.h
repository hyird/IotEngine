#pragma once

#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::edge::persistence {

RUVIA_DB_PROJECTION(
    CatalogEntry,
    RUVIA_DB_COLUMN(node_id, std::string),
    RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(link_id, std::string, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(device_code, std::string, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(protocol, std::string, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(storage_policy, std::string),
    RUVIA_DB_COLUMN(online_timeout, std::string),
    RUVIA_DB_COLUMN(storage_interval, std::string)
);

} // namespace service::edge::persistence

namespace service::edge::metadata {

// Replaces one node hash atomically so readers never observe a partial catalog.
inline constexpr std::string_view kStoreNodeScript = R"lua(
redis.call('DEL', KEYS[1])
for index = 1, #ARGV, 2 do
  redis.call('HSET', KEYS[1], ARGV[index], ARGV[index + 1])
end
return #ARGV / 2
)lua";

} // namespace service::edge::metadata
