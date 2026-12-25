#pragma once

#include <string>

#include <ruvia/db_entity.h>

#include "service/modules/system/identity/identity.tables.entity.h"

namespace service::identity::entities {

RUVIA_DB_ENTITY(UserRoleEntity, "sys_user_role", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(user_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(role_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_PROJECTION(UserDetails, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(username, std::string), RUVIA_DB_COLUMN(nickname, std::string), RUVIA_DB_COLUMN(phone, std::string), RUVIA_DB_COLUMN(email, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(department_id, std::string), RUVIA_DB_COLUMN(department_name, std::string), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string));

} // namespace service::identity::entities
