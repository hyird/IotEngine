#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::vpn::persistence {

RUVIA_DB_PROJECTION(ActivatedEdgePeer, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(network_id, std::string), RUVIA_DB_COLUMN(public_key, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .nullable_ = true }));

} // namespace service::vpn::persistence
