#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>
#include <ruvia/model_json.h>

namespace service::derived::persistence {

RUVIA_DB_PROJECTION(PendingTimer, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(due, std::int64_t), RUVIA_DB_COLUMN(origin, std::string));

RUVIA_DB_PROJECTION(TimerConfiguration, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(node_id, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(config, std::string), RUVIA_DB_COLUMN(io_config, std::string), RUVIA_DB_COLUMN(device_config, std::string));

// Only the trigger is needed by startup recovery. Keep raw packets, connection
// parameters and the (potentially large) window state out of the timer queue.
RUVIA_MODEL(Trigger, RUVIA_REQUIRED_FIELD(device, ruvia::model_string), RUVIA_REQUIRED_FIELD(link, ruvia::model_string), RUVIA_REQUIRED_FIELD(model, ruvia::model_string), RUVIA_REQUIRED_FIELD(code, ruvia::model_string), RUVIA_REQUIRED_FIELD(protocol, ruvia::model_string), RUVIA_REQUIRED_FIELD(connection, ruvia::model_string), RUVIA_REQUIRED_FIELD(policy, ruvia::model_string), RUVIA_REQUIRED_FIELD(interval, std::int64_t), RUVIA_REQUIRED_FIELD(onlineWindow, std::int64_t), RUVIA_REQUIRED_FIELD(digest, ruvia::model_string), RUVIA_REQUIRED_FIELD(epoch, std::int64_t), RUVIA_REQUIRED_FIELD(key, ruvia::model_string), RUVIA_REQUIRED_FIELD(record, ruvia::model_string), RUVIA_REQUIRED_FIELD(sequence, ruvia::model_string), RUVIA_REQUIRED_FIELD(at, std::int64_t));

RUVIA_MODEL(StoredCalculation, RUVIA_REQUIRED_FIELD(plan, ruvia::model_string), RUVIA_REQUIRED_FIELD(trigger, Trigger), RUVIA_REQUIRED_FIELD(state, ruvia::json_value));

} // namespace service::derived::persistence
