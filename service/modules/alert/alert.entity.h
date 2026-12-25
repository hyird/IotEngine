#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::alert::entities {

RUVIA_DB_PROJECTION(AlertRuleChange, RUVIA_DB_COLUMN(enabled, bool), RUVIA_DB_COLUMN(changed, bool));
RUVIA_DB_PROJECTION(AlertRecordSnapshot, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(json, std::string));
RUVIA_DB_PROJECTION(AlertPageRow, RUVIA_DB_COLUMN(total, std::int64_t), RUVIA_DB_COLUMN(id, ruvia::uuid, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(json, std::string, ruvia::db_column_options{ .nullable_ = true }));

} // namespace service::alert::entities
