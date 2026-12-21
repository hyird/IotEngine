#pragma once
#include <string>
#include <string_view>

#include <ruvia/redis_entity.h>

namespace service::packet_log {
// 轮次与报文的原子更新使用 Redis Lua；公开 ORM 无法表达多 Hash/ZSET 事务。
struct DebugAcquisitionStorage {
    static constexpr std::string_view prefix = "iot:debug:v4:acquisition:";
};

RUVIA_REDIS_ENTITY(DebugAcquisitionHash, "iot:debug:v4:acquisition", RUVIA_REDIS_COLUMN(acquisition_id, ruvia::model_string, ruvia::redis_column_options{ .primary_key_ = true }), RUVIA_REDIS_COLUMN(link_id, ruvia::model_string), RUVIA_REDIS_COLUMN(device_id, ruvia::model_string), RUVIA_REDIS_COLUMN(source, ruvia::model_string), RUVIA_REDIS_COLUMN(state, ruvia::model_string), RUVIA_REDIS_COLUMN(started_at_ms, ruvia::model_string), RUVIA_REDIS_COLUMN(finished_at_ms, ruvia::model_string), RUVIA_REDIS_COLUMN(last_packet_at_ms, ruvia::model_string), RUVIA_REDIS_COLUMN(created_ms, ruvia::model_string), RUVIA_REDIS_COLUMN(link_index, ruvia::model_string), RUVIA_REDIS_COLUMN(device_index, ruvia::model_string));

// 同一报文 Hash 由设备和链路 ZSET 引用。公开 ORM 不支持跨 Hash/ZSET 的
// 原子状态推进、双索引裁剪及引用回收，因此这些操作由 service 中的 Lua 完成。
RUVIA_REDIS_ENTITY(DebugPacketHash, "iot:debug:v4:packet", RUVIA_REDIS_COLUMN(event_id, ruvia::model_string, ruvia::redis_column_options{ .primary_key_ = true }), RUVIA_REDIS_COLUMN(acquisition_id, ruvia::model_string), RUVIA_REDIS_COLUMN(link_id, ruvia::model_string), RUVIA_REDIS_COLUMN(device_id, ruvia::model_string), RUVIA_REDIS_COLUMN(direction, ruvia::model_string), RUVIA_REDIS_COLUMN(source, ruvia::model_string), RUVIA_REDIS_COLUMN(address, ruvia::model_string), RUVIA_REDIS_COLUMN(edge_node_id, ruvia::model_string), RUVIA_REDIS_COLUMN(edge_node_name, ruvia::model_string), RUVIA_REDIS_COLUMN(payload_hex, ruvia::model_string), RUVIA_REDIS_COLUMN(time_ms, ruvia::model_string), RUVIA_REDIS_COLUMN(offset, ruvia::model_string), RUVIA_REDIS_COLUMN(transport_status, ruvia::model_string), RUVIA_REDIS_COLUMN(response_status, ruvia::model_string), RUVIA_REDIS_COLUMN(parse_status, ruvia::model_string), RUVIA_REDIS_COLUMN(reason, ruvia::model_string), RUVIA_REDIS_COLUMN(parsed_json, ruvia::model_string), RUVIA_REDIS_COLUMN(reply_to_packet_id, ruvia::model_string), RUVIA_REDIS_COLUMN(revision, ruvia::model_string), RUVIA_REDIS_COLUMN(created_ms, ruvia::model_string), RUVIA_REDIS_COLUMN(link_index, ruvia::model_string), RUVIA_REDIS_COLUMN(device_index, ruvia::model_string));

} // namespace service::packet_log
