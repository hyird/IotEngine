#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::alert::persistence {

RUVIA_DB_ENTITY(
    AlertDeadlineEntity,
    "alert_deadline",
    RUVIA_DB_COLUMN(rule_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(due_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int })
);

RUVIA_DB_PROJECTION(RuleDefinition, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(version, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(severity, std::string), RUVIA_DB_COLUMN(conditions, std::string), RUVIA_DB_COLUMN(logic, std::string), RUVIA_DB_COLUMN(silence_duration, std::int32_t), RUVIA_DB_COLUMN(recovery_condition, std::string), RUVIA_DB_COLUMN(recovery_wait_seconds, std::int32_t));
RUVIA_DB_PROJECTION(RuleProgress, RUVIA_DB_COLUMN(rule_id, std::string), RUVIA_DB_COLUMN(triggered, std::int64_t), RUVIA_DB_COLUMN(open, bool));

} // namespace service::alert::persistence
