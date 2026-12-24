#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::telemetry::persistence {

RUVIA_DB_PROJECTION(Snapshot, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(latest, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(anchors, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(recent, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(last_report_at_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(received, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(online_until_ms, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(derived, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(TailFrame, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(at, std::int64_t), RUVIA_DB_COLUMN(received, std::int64_t), RUVIA_DB_COLUMN(layout_id, std::string), RUVIA_DB_COLUMN(readings, std::string), RUVIA_DB_COLUMN(quality, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(ReplayId, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(at, std::int64_t), RUVIA_DB_COLUMN(received, std::int64_t));

} // namespace service::telemetry::persistence
