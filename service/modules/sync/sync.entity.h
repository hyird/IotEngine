#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

#include "service/common/ops.entity.h"

namespace service::sync::entities {

using service::common::entities::DataSyncRuleEntity;
using service::common::entities::DataSyncStateEntity;

RUVIA_DB_PROJECTION(RulePageRow, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(source_device_id, std::string), RUVIA_DB_COLUMN(source_device_name, std::string), RUVIA_DB_COLUMN(source_point_id, std::string), RUVIA_DB_COLUMN(target_device_id, std::string), RUVIA_DB_COLUMN(target_device_name, std::string), RUVIA_DB_COLUMN(target_point_id, std::string), RUVIA_DB_COLUMN(expression, std::string), RUVIA_DB_COLUMN(deadband, double), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string), RUVIA_DB_COLUMN(source_value, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(target_value, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(synced_at, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(sync_status, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(sync_error, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(command_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(command_status, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(command_reason, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(total, std::int64_t), RUVIA_DB_COLUMN(lower_limit, double, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(upper_limit, double, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(clamped, bool, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(DerivedPointConfig, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(derived, std::string));

} // namespace service::sync::entities
