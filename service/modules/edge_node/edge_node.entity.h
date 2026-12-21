#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>
#include <ruvia/model_schema.h>

namespace service::edge_node::entities {

// Redis ORM does not expose its encoded physical key for a fenced Lua write.
// This fixed-key JSON mapping is used by GET and the atomic compare-and-publish.
RUVIA_MODEL(IoStateEntity, RUVIA_OPTIONAL_FIELD(sequence, ruvia::model_string), RUVIA_REQUIRED_FIELD(node_id, ruvia::model_string), RUVIA_REQUIRED_FIELD(session, ruvia::model_string), RUVIA_REQUIRED_FIELD(observed_at_ms, std::int64_t), RUVIA_REQUIRED_FIELD(snapshot, ruvia::model_string));

// 固件上传暂存目录恢复的 Redis 认领键（SET NX）：每个进程实例只由认领的 Service Worker 恢复一次。
inline std::string firmwareUploadRecoveryKey(std::string_view instanceId) {
    return "iot:edge:firmware:upload-recovery:" + std::string(instanceId);
}

RUVIA_DB_ENTITY(
    EdgeDtuEntity,
    "edge_dtu",
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(channel_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(config, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }),
    RUVIA_DB_COLUMN(wire_hex, std::string),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } })
);

RUVIA_DB_ENTITY(
    EdgeNodeEntity,
    "edge_node",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(platform_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(imei, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 15 }),
    RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 100 }),
    RUVIA_DB_COLUMN(model, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 128, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(software_version, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 32, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(hostname, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(architecture, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 32, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(openwrt_release, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(enrollment_status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20, .default_expression_ = ruvia::fixed_string{ "'pending'::character varying" } }),
    RUVIA_DB_COLUMN(group_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(sort_order, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "0" } }),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{\"log\": {\"level\": \"info\"}, \"config\": {\"state\": \"idle\", \"message\": \"\", \"activeVersion\": 0, \"desiredVersion\": 0}, \"outbox\": {\"bytes\": 0, \"records\": 0}}'::jsonb" } }),
    RUVIA_DB_COLUMN(capability, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }),
    RUVIA_DB_COLUMN(mobile, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }),
    RUVIA_DB_COLUMN(last_seen_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(approved_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(approved_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(network_config_version, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "0" } })
);

RUVIA_DB_ENTITY(
    EdgeNodeGroupEntity,
    "edge_node_group",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 100 }),
    RUVIA_DB_COLUMN(parent_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .enum_name_ = ruvia::fixed_string{ "status_enum" }, .default_expression_ = ruvia::fixed_string{ "'enabled'::status_enum" } }),
    RUVIA_DB_COLUMN(sort_order, std::int32_t, ruvia::db_column_options{ .default_expression_ = ruvia::fixed_string{ "0" } }),
    RUVIA_DB_COLUMN(remark, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 500 }),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true })
);

RUVIA_DB_ENTITY(
    EdgeNodeInterfaceEntity,
    "edge_node_interface",
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 32 }),
    RUVIA_DB_COLUMN(display_name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(mac, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 17 }),
    RUVIA_DB_COLUMN(is_up, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(is_bridge, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(ipv4, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 15 }),
    RUVIA_DB_COLUMN(prefix_length, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .nullable_ = true }),
    RUVIA_DB_COLUMN(gateway, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 15 }),
    RUVIA_DB_COLUMN(bridge_ports, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } })
);

RUVIA_DB_ENTITY(
    EdgeNodeNetworkEntity,
    "edge_node_network",
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 32 }),
    RUVIA_DB_COLUMN(address_mode, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 12 }),
    RUVIA_DB_COLUMN(device, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 32, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(is_up, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(is_bridge, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(ipv4, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 15 }),
    RUVIA_DB_COLUMN(prefix_length, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .nullable_ = true }),
    RUVIA_DB_COLUMN(gateway, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 15 }),
    RUVIA_DB_COLUMN(bridge_ports, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(dhcp_server, bool, ruvia::db_column_options{ .nullable_ = true })
);

RUVIA_DB_ENTITY(
    EdgeNodeSerialEntity,
    "edge_node_serial",
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(path, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 96 }),
    RUVIA_DB_COLUMN(display_name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(available, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(rs485, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } })
);

RUVIA_DB_ENTITY(
    EdgeFirmwareEntity,
    "edge_firmware",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(version, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }),
    RUVIA_DB_COLUMN(file_name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 255 }),
    RUVIA_DB_COLUMN(storage_path, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }),
    RUVIA_DB_COLUMN(sha256, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }),
    RUVIA_DB_COLUMN(size_bytes, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }),
    RUVIA_DB_COLUMN(download_token, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } })
);

RUVIA_DB_ENTITY(
    EdgeTaskEntity,
    "edge_task",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(task_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 30 }),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20, .default_expression_ = ruvia::fixed_string{ "'pending'::character varying" } }),
    RUVIA_DB_COLUMN(request, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }),
    RUVIA_DB_COLUMN(result, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(completed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true })
);

RUVIA_DB_PROJECTION(EdgeGroupSummary, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(parent_id, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(sort_order, std::int32_t), RUVIA_DB_COLUMN(remark, std::string), RUVIA_DB_COLUMN(node_count, std::int64_t));

RUVIA_DB_PROJECTION(NodeCapability, RUVIA_DB_COLUMN(enrollment_status, std::string), RUVIA_DB_COLUMN(capability, bool));

RUVIA_DB_PROJECTION(GatewayCapability, RUVIA_DB_COLUMN(enrollment_status, std::string), RUVIA_DB_COLUMN(gateway, bool), RUVIA_DB_COLUMN(config, bool));

RUVIA_DB_PROJECTION(NetworkCapability, RUVIA_DB_COLUMN(enrollment_status, std::string), RUVIA_DB_COLUMN(network_config, bool), RUVIA_DB_COLUMN(network_config_version, std::int64_t), RUVIA_DB_COLUMN(managed_network, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(IoBindingDetails, RUVIA_DB_COLUMN(channel, std::string), RUVIA_DB_COLUMN(device, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(point, std::string));

RUVIA_DB_PROJECTION(IoTaskDetails, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(channel, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(message, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(uncertain, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(EdgeTaskSummary, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(task_type, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(message, std::string), RUVIA_DB_COLUMN(progress_percent, std::int64_t), RUVIA_DB_COLUMN(downloaded_bytes, std::int64_t), RUVIA_DB_COLUMN(total_bytes, std::int64_t), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string));

// 节点控制回执以 Redis String 保存 Protobuf 字节（日志、日志等级及网关配置）。
// 固定 Hash ORM 无法映射该标量；键由 service::message::edge 定义，读取方不复制键名。
struct NodeResultRecord final {
    std::string protobufBytes;
};

} // namespace service::edge_node::entities
