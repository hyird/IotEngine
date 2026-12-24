#pragma once

#include <string>

#include <ruvia/db_entity.h>

namespace service::telemetry::latest::persistence {

// 设备的展示目录；取值来自设备状态。
RUVIA_DB_PROJECTION(LiveDirectory, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(config, std::string), RUVIA_DB_COLUMN(io_config, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(derived_config, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(bindings, std::string, ruvia::db_column_options{ .nullable_ = true }));

} // namespace service::telemetry::latest::persistence
