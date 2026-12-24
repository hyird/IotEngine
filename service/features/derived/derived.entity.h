#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>
#include <ruvia/model_json.h>

namespace service::derived::persistence {

RUVIA_DB_PROJECTION(PendingDeadline, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(due, std::int64_t));

RUVIA_DB_PROJECTION(CurrentConfiguration, RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(node_id, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(config, std::string), RUVIA_DB_COLUMN(io_config, std::string), RUVIA_DB_COLUMN(device_config, std::string));

// 最近一次推进窗口的样本信封；到期输出沿用其归属与存储策略。
// digest 是不可变的报文来源；旧检查点没有用于窗口身份的业务内容摘要。
RUVIA_MODEL(Trigger, RUVIA_REQUIRED_FIELD(device, ruvia::model_string), RUVIA_REQUIRED_FIELD(link, ruvia::model_string), RUVIA_REQUIRED_FIELD(model, ruvia::model_string), RUVIA_REQUIRED_FIELD(code, ruvia::model_string), RUVIA_REQUIRED_FIELD(protocol, ruvia::model_string), RUVIA_REQUIRED_FIELD(connection, ruvia::model_string), RUVIA_REQUIRED_FIELD(session, std::uint64_t), RUVIA_REQUIRED_FIELD(policy, ruvia::model_string), RUVIA_REQUIRED_FIELD(interval, std::int64_t), RUVIA_REQUIRED_FIELD(onlineWindow, std::int64_t), RUVIA_REQUIRED_FIELD(digest, ruvia::model_string), RUVIA_OPTIONAL_FIELD(content, ruvia::model_string), RUVIA_REQUIRED_FIELD(key, ruvia::model_string), RUVIA_REQUIRED_FIELD(record, ruvia::model_string), RUVIA_REQUIRED_FIELD(at, std::int64_t));

RUVIA_MODEL(StoredCalculation, RUVIA_REQUIRED_FIELD(plan, ruvia::model_string), RUVIA_REQUIRED_FIELD(trigger, Trigger), RUVIA_REQUIRED_FIELD(state, ruvia::json_value));

} // namespace service::derived::persistence
