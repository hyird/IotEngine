#pragma once

#include <string>

#include <ruvia/db_entity.h>

namespace service::identity::entities {

RUVIA_DB_PROJECTION(UserDetails, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(username, std::string), RUVIA_DB_COLUMN(nickname, std::string), RUVIA_DB_COLUMN(phone, std::string), RUVIA_DB_COLUMN(email, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(department_id, std::string), RUVIA_DB_COLUMN(department_name, std::string), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string));

} // namespace service::identity::entities
