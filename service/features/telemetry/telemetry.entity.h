#pragma once

#include <cstdint>
#include <memory_resource>
#include <string>

#include <db_entity.h>
#include <db_query.h>

// device 复用 service::configuration::persistence::DeviceEntity，device_latest_value 复用
// service::telemetry::latest::persistence::DeviceLatestValueEntity；alert_input_state 归 alert.entity.h。
namespace service::telemetry::persistence {

RUVIA_DB_ENTITY(DeviceDataEntity, "device_data", RUVIA_DB_COLUMN(configuration_digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(link_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(protocol, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }), RUVIA_DB_COLUMN(data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }), RUVIA_DB_COLUMN(report_time, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .primary_key_ = true }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(connection_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(source, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }), RUVIA_DB_COLUMN(occurred_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz }), RUVIA_DB_COLUMN(raw_payload_hex, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }), RUVIA_DB_COLUMN(model_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }))

RUVIA_DB_ENTITY(DeviceDataIngestStateEntity, "device_data_ingest_state", RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(last_observed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_observed_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(last_data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .nullable_ = true }), RUVIA_DB_COLUMN(previous_data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .nullable_ = true }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }))

// 存储间隔锚点：每台设备每条存储流（主协议或附加 ExternalIO 方案的模型 ID、平台派生值 derived、无模型样本 device）
// 最近一条非 history_only 落库历史的观测时间。
RUVIA_DB_ENTITY(DeviceDataStorageStateEntity, "device_data_storage_state", RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(stream, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 36 }), RUVIA_DB_COLUMN(last_stored_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz }))

} // namespace service::telemetry::persistence
