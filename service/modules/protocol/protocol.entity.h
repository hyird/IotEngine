#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

#include "service/modules/protocol/protocol.tables.entity.h"

namespace service::protocol::entities {

RUVIA_DB_PROJECTION(ConfigBinding, RUVIA_DB_COLUMN(device, std::string), RUVIA_DB_COLUMN(node, std::string));

RUVIA_DB_PROJECTION(DeviceDerivedSources, RUVIA_DB_COLUMN(primary_id, std::string), RUVIA_DB_COLUMN(primary_config, std::string), RUVIA_DB_COLUMN(io_config, std::string), RUVIA_DB_COLUMN(derived, std::string), RUVIA_DB_COLUMN(device, std::string), RUVIA_DB_COLUMN(node, std::string), RUVIA_DB_COLUMN(io_id, std::string));

RUVIA_DB_PROJECTION(EdgeDerivedDevice, RUVIA_DB_COLUMN(device, std::string), RUVIA_DB_COLUMN(node, std::string), RUVIA_DB_COLUMN(capability, std::string), RUVIA_DB_COLUMN(primary_id, std::string), RUVIA_DB_COLUMN(primary_config, std::string), RUVIA_DB_COLUMN(io_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(io_config, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(derived, std::string, ruvia::db_column_options{ .nullable_ = true }));

} // namespace service::protocol::entities
