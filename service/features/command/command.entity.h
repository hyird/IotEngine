#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>
#include <ruvia/model_json.h>

namespace service::command::persistence {

// 本地接入身份和协议选项与命令同事务保存；ID、设备和有序要素直接读操作行。
RUVIA_MODEL(
    LocalDelivery,
    RUVIA_REQUIRED_FIELD(instanceId, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(connectionId, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(executionVersion, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(sessionEpoch, std::uint64_t),
    RUVIA_REQUIRED_FIELD(linkId, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(transport, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(mqttMessageId, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(createdAtMs, std::int64_t),
    RUVIA_REQUIRED_FIELD(high, bool)
);

// EdgeNode 的二进制 List 保留设备协议的确认边界。按容量接收有序前缀，不裁剪旧命令。
inline constexpr std::string_view kEdgeCommandBatch = R"lua(
local accepted=math.min(#ARGV-1,tonumber(ARGV[1])-redis.call('LLEN',KEYS[1]))
if accepted<=0 then return 0 end
redis.call('RPUSH',KEYS[1],unpack(ARGV,2,accepted+1))
return accepted
)lua";

RUVIA_DB_ENTITY(CommandRequestEntity, "command_request", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(actor, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }), RUVIA_DB_COLUMN(idempotency_key, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_PROJECTION(ClaimedCommand, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(queue_key, std::string), RUVIA_DB_COLUMN(queue_kind, std::string), RUVIA_DB_COLUMN(payload, std::string), RUVIA_DB_COLUMN(node_id, std::string), RUVIA_DB_COLUMN(max_length, std::int32_t), RUVIA_DB_COLUMN(device_id, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(elements, std::string));
RUVIA_DB_PROJECTION(PriorRequest, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(same, bool));
RUVIA_DB_PROJECTION(EdgeRoute, RUVIA_DB_COLUMN(edge_node_id, std::string), RUVIA_DB_COLUMN(remote_control, bool), RUVIA_DB_COLUMN(applied, bool));

} // namespace service::command::persistence
