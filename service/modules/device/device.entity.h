#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

#include "service/common/device.entity.h"

namespace service::device::entities {
// 连接租约与永久遥测投影分别存储。跨键有效性读取需要 Redis Lua，
// ORM 无法原子读取连接 TTL、链路归属、最后上报时间和遥测运行状态。
// 返回 {connection_id, last_report_at_ms, state, state_reason}；连接无效时 connection_id 为空。
inline constexpr std::string_view kDeviceConnectionStateScript = R"lua(
local runtime = redis.call('HMGET', KEYS[1], 'last_report_at_ms', 'state', 'state_reason')
local report = runtime[1] or ''
local state = runtime[2] or ''
local reason = runtime[3] or ''
local route = redis.call('HMGET', KEYS[2],
  'connection_id', 'instance_id', 'worker_id', 'worker_instance_id', 'session_epoch', 'link_id')
if redis.call('PTTL', KEYS[2]) <= 0 then return {'', report, state, reason} end
for index = 1, 6 do
  if not route[index] or route[index] == '' then return {'', report, state, reason} end
end
if not string.match(route[3], '^%d+$') or not string.match(route[5], '^[1-9]%d*$') then
  return {'', report, state, reason}
end
if redis.call('GET', ARGV[1] .. route[6]) ~= route[2] then return {'', report, state, reason} end
if redis.call('PUBSUB', 'NUMSUB', ARGV[2] .. route[2])[2] == 0 then return {'', report, state, reason} end
return {route[1], report, state, reason}
)lua";

// 设备调试空闲租约/看守键；字符串值为外部契约，不可变更。
inline std::string debugLeaseKey(std::string_view deviceId) {
    std::string key = "iot:debug:lease:device:";
    key.append(deviceId);
    return key;
}

inline std::string debugWatchKey(std::string_view deviceId) {
    std::string key = "iot:debug:watch:device:";
    key.append(deviceId);
    return key;
}

using service::common::entities::DeviceDataAcquisitionEntity;
using service::common::entities::DeviceDataEntity;
using service::common::entities::DeviceEntity;
using service::common::entities::DeviceModelEntity;
using service::common::entities::ExternalIoBindingEntity;
using service::common::entities::ExternalIoSourceEntity;

RUVIA_DB_ENTITY(DeviceGroupEntity, "device_group", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 100 }), RUVIA_DB_COLUMN(parent_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::inferred, .enum_name_ = ruvia::fixed_string{ "status_enum" }, .default_expression_ = ruvia::fixed_string{ "'enabled'::status_enum" } }), RUVIA_DB_COLUMN(sort_order, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "0" } }), RUVIA_DB_COLUMN(remark, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }));

// 设备与设备分组共享授权变更的安全审计记录；modules 内唯一写入方为设备共享，故由 device 映射。
RUVIA_DB_ENTITY(SecurityAuditLogEntity, "security_audit_log", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(actor_user_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(action, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 100 }), RUVIA_DB_COLUMN(resource_type, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 50 }), RUVIA_DB_COLUMN(resource_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(outcome, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20 }), RUVIA_DB_COLUMN(reason, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(details, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }), RUVIA_DB_COLUMN(occurred_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_PROJECTION(DeviceActorPermissions, RUVIA_DB_COLUMN(department_id, std::string), RUVIA_DB_COLUMN(superadmin, bool), RUVIA_DB_COLUMN(can_edit, bool), RUVIA_DB_COLUMN(can_delete, bool), RUVIA_DB_COLUMN(can_share, bool), RUVIA_DB_COLUMN(can_command, bool), RUVIA_DB_COLUMN(can_group_share, bool), RUVIA_DB_COLUMN(department_path, std::string));

RUVIA_DB_PROJECTION(DeviceShare, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(subject_type, std::string), RUVIA_DB_COLUMN(subject_id, std::string), RUVIA_DB_COLUMN(subject_name, std::string), RUVIA_DB_COLUMN(access_level, std::string), RUVIA_DB_COLUMN(source_type, std::string), RUVIA_DB_COLUMN(source_group_id, std::string), RUVIA_DB_COLUMN(source_group_name, std::string), RUVIA_DB_COLUMN(inherited, bool), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string));

RUVIA_DB_PROJECTION(DeviceShareTarget, RUVIA_DB_COLUMN(subject_type, std::string), RUVIA_DB_COLUMN(subject_id, std::string), RUVIA_DB_COLUMN(subject_name, std::string));

RUVIA_DB_PROJECTION(DeviceGroupDetails, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(parent_id, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(sort_order, std::int64_t), RUVIA_DB_COLUMN(remark, std::string), RUVIA_DB_COLUMN(device_count, std::int64_t), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string), RUVIA_DB_COLUMN(created_by, std::string));

RUVIA_DB_PROJECTION(DeviceDetails, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(target_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(protocol_config_id, std::string), RUVIA_DB_COLUMN(group_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(online_timeout, std::int64_t), RUVIA_DB_COLUMN(remote_control, bool), RUVIA_DB_COLUMN(modbus_mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(slave_id, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(timezone, std::string), RUVIA_DB_COLUMN(heartbeat_mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(heartbeat_content, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(registration_mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(registration_content, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(remark, std::string), RUVIA_DB_COLUMN(created_by, std::string), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string), RUVIA_DB_COLUMN(link_name, std::string), RUVIA_DB_COLUMN(link_mode, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(protocol_name, std::string), RUVIA_DB_COLUMN(protocol_type, std::string), RUVIA_DB_COLUMN(read_interval, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(storage_policy, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(element_count, std::int64_t), RUVIA_DB_COLUMN(access_rank, std::int64_t), RUVIA_DB_COLUMN(edge_node_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_node_name, std::string), RUVIA_DB_COLUMN(imei, std::string), RUVIA_DB_COLUMN(edge_transport, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_interface, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_ip, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_port, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(serial_baud_rate, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(serial_data_bits, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(serial_stop_bits, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(serial_parity, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(debug_enabled, bool), RUVIA_DB_COLUMN(link_debug_enabled, bool), RUVIA_DB_COLUMN(parameters, std::string), RUVIA_DB_COLUMN(config, std::string), RUVIA_DB_COLUMN(sort_order, std::int64_t));

RUVIA_DB_PROJECTION(DeviceRealtime, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(remote_control, bool), RUVIA_DB_COLUMN(access_rank, std::int64_t), RUVIA_DB_COLUMN(edge_node_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_transport, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(requires_route, bool));

RUVIA_DB_PROJECTION(DeviceOption, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(remote_control, bool), RUVIA_DB_COLUMN(access_rank, std::int64_t));

RUVIA_DB_PROJECTION(DeviceConnection, RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(edge_node_id, std::string), RUVIA_DB_COLUMN(protocol_config_id, std::string), RUVIA_DB_COLUMN(execution, std::string));

RUVIA_DB_PROJECTION(DeviceDebugState, RUVIA_DB_COLUMN(debug_enabled, bool), RUVIA_DB_COLUMN(created_by, std::string), RUVIA_DB_COLUMN(edge_node_id, std::string));

RUVIA_DB_PROJECTION(ExternalIoNode, RUVIA_DB_COLUMN(node, std::string), RUVIA_DB_COLUMN(capability, std::string), RUVIA_DB_COLUMN(model, std::string));

RUVIA_DB_PROJECTION(DeviceRuntimeIdentity, RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(target, std::string), RUVIA_DB_COLUMN(slave, std::int64_t), RUVIA_DB_COLUMN(registration_mode, std::string), RUVIA_DB_COLUMN(registration_key, std::string), RUVIA_DB_COLUMN(heartbeat_mode, std::string));

RUVIA_DB_PROJECTION(DeviceHistoryPage, RUVIA_DB_COLUMN(payload, std::string), RUVIA_DB_COLUMN(total, std::int64_t));

} // namespace service::device::entities
