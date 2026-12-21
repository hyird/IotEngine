#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>
#include <ruvia/db_query.h>

#include "service/common/device.entity.h"

namespace service::telemetry::persistence {

using service::common::entities::DeviceDataAcquisitionEntity;
using service::common::entities::DeviceDataEntity;

RUVIA_DB_ENTITY(DeviceDataIngestStateEntity, "device_data_ingest_state", RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(last_observed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(last_observed_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(last_data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .nullable_ = true }), RUVIA_DB_COLUMN(previous_data, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .nullable_ = true }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

// 存储间隔锚点：每台设备每条存储流（主协议或附加 ExternalIO 方案的模型 ID、平台派生值 derived、无模型样本 device）
// 最近一条非 history_only 落库历史的观测时间。
RUVIA_DB_ENTITY(DeviceDataStorageStateEntity, "device_data_storage_state", RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(stream, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 36 }), RUVIA_DB_COLUMN(last_stored_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz }));

} // namespace service::telemetry::persistence
