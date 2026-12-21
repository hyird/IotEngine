#pragma once

#include <string>

#include <ruvia/db_entity.h>

namespace service::packet_log::entities {

RUVIA_DB_PROJECTION(DebugTarget, RUVIA_DB_COLUMN(created_by, std::string), RUVIA_DB_COLUMN(edge_node_id, std::string));

} // namespace service::packet_log::entities
