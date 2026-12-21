#pragma once

#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

namespace service::edge::persistence {

RUVIA_DB_PROJECTION(CommandReadback, RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(elements, std::string), RUVIA_DB_COLUMN(model_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(storage_policy, std::string), RUVIA_DB_COLUMN(storage_interval, std::string));

} // namespace service::edge::persistence
