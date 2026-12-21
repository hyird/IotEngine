#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>

#include "service/common/device.entity.h"

namespace service::configuration::persistence {

using service::common::entities::DeviceEntity;
using service::common::entities::DeviceModelEntity;
using service::common::entities::ExternalIoBindingEntity;
using service::common::entities::ExternalIoSourceEntity;
using service::common::entities::LinkEntity;
using service::common::entities::ProtocolConfigEntity;

RUVIA_DB_ENTITY(AcquisitionEpochEntity, "edge_acquisition_epoch", RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(epoch, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .default_expression_ = ruvia::fixed_string{ "0" } }));

RUVIA_DB_PROJECTION(RuntimeLink, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(mode, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(ip, std::string), RUVIA_DB_COLUMN(port, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(debug_enabled, bool));
RUVIA_DB_PROJECTION(RuntimeTarget, RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(ip, std::string), RUVIA_DB_COLUMN(port, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(mqtt, std::string));
RUVIA_DB_PROJECTION(ExternalIoPointBinding, RUVIA_DB_COLUMN(device, std::string), RUVIA_DB_COLUMN(model, std::string), RUVIA_DB_COLUMN(derived, std::string), RUVIA_DB_COLUMN(config, std::string), RUVIA_DB_COLUMN(point, std::string), RUVIA_DB_COLUMN(kind, std::string), RUVIA_DB_COLUMN(channel, std::string));

// JSON ->> 按文本读取，以保留整数形式的十进制和指数配置。
RUVIA_DB_PROJECTION(RuntimeDevice, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(device_code, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(link_id, std::string), RUVIA_DB_COLUMN(target_id, std::string), RUVIA_DB_COLUMN(protocol, std::string), RUVIA_DB_COLUMN(timezone, std::string), RUVIA_DB_COLUMN(online_timeout, std::string), RUVIA_DB_COLUMN(heartbeat_mode, std::string), RUVIA_DB_COLUMN(heartbeat_content, std::string), RUVIA_DB_COLUMN(registration_mode, std::string), RUVIA_DB_COLUMN(registration_content, std::string), RUVIA_DB_COLUMN(modbus_mode, std::string), RUVIA_DB_COLUMN(slave_id, std::string), RUVIA_DB_COLUMN(s7_mode, std::string), RUVIA_DB_COLUMN(s7_connection_type, std::string), RUVIA_DB_COLUMN(s7_rack, std::string), RUVIA_DB_COLUMN(s7_slot, std::string), RUVIA_DB_COLUMN(s7_local_tsap, std::string), RUVIA_DB_COLUMN(s7_remote_tsap, std::string), RUVIA_DB_COLUMN(s7_handshake_timeout, std::string), RUVIA_DB_COLUMN(s7_probe_timeout, std::string), RUVIA_DB_COLUMN(s7_probe_mode, std::string), RUVIA_DB_COLUMN(read_interval, std::string), RUVIA_DB_COLUMN(storage_policy, std::string), RUVIA_DB_COLUMN(storage_interval, std::string), RUVIA_DB_COLUMN(command_fast_read_duration, std::string), RUVIA_DB_COLUMN(command_fast_read_interval, std::string), RUVIA_DB_COLUMN(modbus_merge_gap, std::string), RUVIA_DB_COLUMN(modbus_max_quantity, std::string), RUVIA_DB_COLUMN(model_id, std::string), RUVIA_DB_COLUMN(sl651_response_mode, std::string), RUVIA_DB_COLUMN(debug_enabled, bool), RUVIA_DB_COLUMN(mc_frame, std::string), RUVIA_DB_COLUMN(dlt645_version, std::string), RUVIA_DB_COLUMN(mc_network, std::string), RUVIA_DB_COLUMN(mc_station, std::string), RUVIA_DB_COLUMN(mc_module_io, std::string), RUVIA_DB_COLUMN(mc_multidrop, std::string), RUVIA_DB_COLUMN(mc_monitoring_timer, std::string), RUVIA_DB_COLUMN(fins_destination_network, std::string), RUVIA_DB_COLUMN(fins_destination_node, std::string), RUVIA_DB_COLUMN(fins_destination_unit, std::string), RUVIA_DB_COLUMN(fins_source_network, std::string), RUVIA_DB_COLUMN(fins_source_node, std::string), RUVIA_DB_COLUMN(fins_source_unit, std::string), RUVIA_DB_COLUMN(dlt645_wakeup_bytes, std::string), RUVIA_DB_COLUMN(dlt645_write_password, std::string), RUVIA_DB_COLUMN(dlt645_operator_code, std::string), RUVIA_DB_COLUMN(config, std::string), RUVIA_DB_COLUMN(parameters, std::string), RUVIA_DB_COLUMN(endpoint, std::string), RUVIA_DB_COLUMN(link_name, std::string), RUVIA_DB_COLUMN(link_status, std::string), RUVIA_DB_COLUMN(link_debug_enabled, bool), RUVIA_DB_COLUMN(device_status, std::string), RUVIA_DB_COLUMN(enabled, bool), RUVIA_DB_COLUMN(execution, std::string), RUVIA_DB_COLUMN(available, bool));

} // namespace service::configuration::persistence
