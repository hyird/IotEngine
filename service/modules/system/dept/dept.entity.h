#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::dept::entities {

RUVIA_DB_PROJECTION(DepartmentDetails, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(code, std::string), RUVIA_DB_COLUMN(parent_id, std::string), RUVIA_DB_COLUMN(parent_name, std::string), RUVIA_DB_COLUMN(leader_id, std::string), RUVIA_DB_COLUMN(leader_name, std::string), RUVIA_DB_COLUMN(sort_order, std::int64_t), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string));

} // namespace service::dept::entities
