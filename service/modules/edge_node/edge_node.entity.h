#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_entity.h>

#include "service/common/edge.entity.h"

namespace service::edge_node::entities {

using service::common::entities::EdgeDtuEntity;
using service::common::entities::EdgeFirmwareEntity;
using service::common::entities::EdgeNodeEntity;
using service::common::entities::EdgeNodeInterfaceEntity;
using service::common::entities::EdgeNodeNetworkEntity;
using service::common::entities::EdgeNodeSerialEntity;
using service::common::entities::EdgeTaskEntity;
using service::common::entities::IoStateEntity;
using service::common::entities::NodeResultRecord;

// 固件上传暂存目录恢复的 Redis 认领键（SET NX）：每个进程实例只由认领的 Service Worker 恢复一次。
inline std::string firmwareUploadRecoveryKey(std::string_view instanceId) {
    return "iot:edge:firmware:upload-recovery:" + std::string(instanceId);
}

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

RUVIA_DB_PROJECTION(EdgeGroupSummary, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(parent_id, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(sort_order, std::int32_t), RUVIA_DB_COLUMN(remark, std::string), RUVIA_DB_COLUMN(node_count, std::int64_t));

RUVIA_DB_PROJECTION(NodeCapability, RUVIA_DB_COLUMN(enrollment_status, std::string), RUVIA_DB_COLUMN(capability, bool));

RUVIA_DB_PROJECTION(GatewayCapability, RUVIA_DB_COLUMN(enrollment_status, std::string), RUVIA_DB_COLUMN(gateway, bool), RUVIA_DB_COLUMN(config, bool));

RUVIA_DB_PROJECTION(NetworkCapability, RUVIA_DB_COLUMN(enrollment_status, std::string), RUVIA_DB_COLUMN(network_config, bool), RUVIA_DB_COLUMN(network_config_version, std::int64_t), RUVIA_DB_COLUMN(managed_network, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(IoBindingDetails, RUVIA_DB_COLUMN(channel, std::string), RUVIA_DB_COLUMN(device, std::string), RUVIA_DB_COLUMN(name, std::string), RUVIA_DB_COLUMN(point, std::string));

RUVIA_DB_PROJECTION(IoTaskDetails, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(channel, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(message, std::string, ruvia::db_column_options{ .nullable_ = true }), RUVIA_DB_COLUMN(uncertain, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(EdgeTaskSummary, RUVIA_DB_COLUMN(id, std::string), RUVIA_DB_COLUMN(task_type, std::string), RUVIA_DB_COLUMN(status, std::string), RUVIA_DB_COLUMN(message, std::string), RUVIA_DB_COLUMN(progress_percent, std::int64_t), RUVIA_DB_COLUMN(downloaded_bytes, std::int64_t), RUVIA_DB_COLUMN(total_bytes, std::int64_t), RUVIA_DB_COLUMN(created_at, std::string), RUVIA_DB_COLUMN(updated_at, std::string));

} // namespace service::edge_node::entities
