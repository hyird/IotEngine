#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

#include "service/modules/link/link.tables.entity.h"

namespace service::link::entities {

RUVIA_DB_PROJECTION(LinkDetails, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(created_by, std::string), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string), RUVIA_DB_COLUMN(execution, std::string), RUVIA_DB_COLUMN(edge_node_id, std::string), RUVIA_DB_COLUMN(debug_enabled, bool), RUVIA_DB_COLUMN(endpoint, std::string));

RUVIA_DB_PROJECTION(EditableLink, RUVIA_DB_COLUMN(mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(created_by, std::string), RUVIA_DB_COLUMN(endpoint, std::string));

RUVIA_DB_PROJECTION(MqttClient, RUVIA_DB_COLUMN(host, std::string), RUVIA_DB_COLUMN(port, std::int64_t), RUVIA_DB_COLUMN(client_id, std::string));

RUVIA_DB_PROJECTION(LinkPageCount, RUVIA_DB_COLUMN(total, std::int64_t));

RUVIA_DB_PROJECTION(EndpointMatch, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(same_settings, bool), RUVIA_DB_COLUMN(protocol, std::string));

} // namespace service::link::entities
