#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::role::entities {

RUVIA_DB_PROJECTION(UserRoleRow, RUVIA_DB_COLUMN(user_id, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(code, std::string));

RUVIA_DB_PROJECTION(GrantedRole, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(code, std::string), RUVIA_DB_COLUMN(permissions, std::string), RUVIA_DB_COLUMN(department_id, std::string), RUVIA_DB_COLUMN(department_path, std::string), RUVIA_DB_COLUMN(enabled_department_path, std::string));

} // namespace service::role::entities
