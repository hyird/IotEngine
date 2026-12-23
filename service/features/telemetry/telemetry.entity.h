#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::telemetry::persistence {

// 只有第一次接管设备或重试未确认批次时才从数据库装载。
RUVIA_DB_PROJECTION(Checkpoint, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(points, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(anchors, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(last_sequence, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(last_report_at_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(online_until_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(derived, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(derived_base, std::string, ruvia::db_column_options{ .nullable_ = true }));

} // namespace service::telemetry::persistence
