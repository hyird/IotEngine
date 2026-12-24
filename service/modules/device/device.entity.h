#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

#include "service/modules/device/device.tables.entity.h"

namespace service::device::entities {
// 设备视图和命令共用一次原子校验，不延长连接有效期。ARGV：本进程、Collector 数量、可选的命令投影。
inline constexpr std::string_view kDeviceConnectionStateScript = R"lua(
if redis.call('PTTL', KEYS[1]) <= 0 then return false end
local route = redis.call('HMGET', KEYS[1],
  'worker_id', 'instance_id', 'connection_id', 'session_epoch', 'worker_instance_id', 'link_id')
for index = 1, 6 do
  if not route[index] or route[index] == '' then return false end
end
if route[2] ~= ARGV[1] or not route[1]:match('^%d+$') or tonumber(route[1]) >= tonumber(ARGV[2]) then return false end
local epoch = route[4]
if not epoch:match('^[1-9]%d*$') or #epoch > 19 or (#epoch == 19 and epoch > '9223372036854775807') then return false end
if ARGV[3] == 'command' then return {route[1], route[2], route[3], epoch} end
return route[3]
)lua";

RUVIA_DB_PROJECTION(DebugState, RUVIA_DB_COLUMN(debug_enabled, bool), RUVIA_DB_COLUMN(edge_node_id, std::string));

RUVIA_DB_PROJECTION(DeviceOrderResult, RUVIA_DB_COLUMN(complete, bool), RUVIA_DB_COLUMN(valid_group, bool));

RUVIA_DB_PROJECTION(DeviceShare, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(subject_type, std::string), RUVIA_DB_COLUMN(subject_id, std::string), RUVIA_DB_COLUMN(subject_name, std::string), RUVIA_DB_COLUMN(access_level, std::string), RUVIA_DB_COLUMN(source_type, std::string), RUVIA_DB_COLUMN(source_group_id, std::string), RUVIA_DB_COLUMN(source_group_name, std::string), RUVIA_DB_COLUMN(inherited, bool), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string));

RUVIA_DB_PROJECTION(DeviceShareTarget, RUVIA_DB_COLUMN(subject_type, std::string), RUVIA_DB_COLUMN(subject_id, std::string), RUVIA_DB_COLUMN(subject_name, std::string));

RUVIA_DB_PROJECTION(DeviceGroupDetails, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(parent_id, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(sort_order, std::int64_t), RUVIA_DB_COLUMN(remark, std::string), RUVIA_DB_COLUMN(device_count, std::int64_t), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string), RUVIA_DB_COLUMN(created_by, std::string));

RUVIA_DB_PROJECTION(DeviceDetails, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(target_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(protocol_config_id, std::string), RUVIA_DB_COLUMN(group_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(online_timeout, std::int64_t), RUVIA_DB_COLUMN(remote_control, bool), RUVIA_DB_COLUMN(modbus_mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(slave_id, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(timezone, std::string), RUVIA_DB_COLUMN(heartbeat_mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(heartbeat_content, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(registration_mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(registration_content, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(remark, std::string), RUVIA_DB_COLUMN(created_by, std::string), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string), RUVIA_DB_COLUMN(link_name, std::string), RUVIA_DB_COLUMN(link_mode, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(protocol_name, std::string), RUVIA_DB_COLUMN(protocol_type, std::string), RUVIA_DB_COLUMN(read_interval, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(storage_policy, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(element_count, std::int64_t), RUVIA_DB_COLUMN(access_rank, std::int64_t), RUVIA_DB_COLUMN(edge_node_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_node_name, std::string), RUVIA_DB_COLUMN(imei, std::string), RUVIA_DB_COLUMN(edge_transport, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_interface, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_ip, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_port, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(serial_baud_rate, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(serial_data_bits, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(serial_stop_bits, std::int64_t, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(serial_parity, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(debug_enabled, bool), RUVIA_DB_COLUMN(link_debug_enabled, bool), RUVIA_DB_COLUMN(parameters, std::string), RUVIA_DB_COLUMN(config, std::string), RUVIA_DB_COLUMN(sort_order, std::int64_t));

RUVIA_DB_PROJECTION(DeviceRealtime, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(remote_control, bool), RUVIA_DB_COLUMN(access_rank, std::int64_t), RUVIA_DB_COLUMN(edge_node_id, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(edge_transport, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(requires_route, bool));

RUVIA_DB_PROJECTION(DeviceOption, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(remote_control, bool), RUVIA_DB_COLUMN(access_rank, std::int64_t));

RUVIA_DB_PROJECTION(DeviceConnection, RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(edge_node_id, std::string), RUVIA_DB_COLUMN(protocol_config_id, std::string), RUVIA_DB_COLUMN(execution, std::string));

RUVIA_DB_PROJECTION(ExternalIoNode, RUVIA_DB_COLUMN(node, std::string), RUVIA_DB_COLUMN(capability, std::string), RUVIA_DB_COLUMN(model, std::string));

RUVIA_DB_PROJECTION(DeviceRuntimeIdentity, RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(mode, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(target, std::string), RUVIA_DB_COLUMN(slave, std::int64_t), RUVIA_DB_COLUMN(registration_mode, std::string), RUVIA_DB_COLUMN(registration_key, std::string), RUVIA_DB_COLUMN(heartbeat_mode, std::string));

RUVIA_DB_PROJECTION(HistoryFrameRow, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(at, std::int64_t), RUVIA_DB_COLUMN(received, std::int64_t), RUVIA_DB_COLUMN(report_time, std::string), RUVIA_DB_COLUMN(layout_id, std::string), RUVIA_DB_COLUMN(readings, std::string), RUVIA_DB_COLUMN(quality, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(raw_payloads, std::string));

} // namespace service::device::entities
