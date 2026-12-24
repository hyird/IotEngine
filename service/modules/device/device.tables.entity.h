#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <ruvia/db_entity.h>

namespace service::device::entities {

RUVIA_DB_ENTITY(DeviceGroupEntity, "device_group", RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 100 }), RUVIA_DB_COLUMN(parent_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::inferred, .enum_name_ = ruvia::fixed_string{ "status_enum" }, .default_expression_ = ruvia::fixed_string{ "'enabled'::status_enum" } }), RUVIA_DB_COLUMN(sort_order, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "0" } }), RUVIA_DB_COLUMN(remark, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }), RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }));

// 非空的 protocol_address 由 device_channel_binding 触发器按链路协议与 protocol_params 计算，ORM 只读。
RUVIA_DB_ENTITY(
    DeviceEntity,
    "device",
    RUVIA_DB_COLUMN(debug_enabled, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 100 }),
    RUVIA_DB_COLUMN(link_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(protocol_config_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(group_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::inferred, .enum_name_ = ruvia::fixed_string{ "status_enum" }, .default_expression_ = ruvia::fixed_string{ "'enabled'::status_enum" } }),
    RUVIA_DB_COLUMN(protocol_params, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }),
    RUVIA_DB_COLUMN(remark, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(protocol_address, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .read_only_ = true })
);

RUVIA_DB_ENTITY(
    TelemetryLayoutEntity,
    "telemetry_layout",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(protocol, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }),
    RUVIA_DB_COLUMN(source, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text }),
    RUVIA_DB_COLUMN(function_code, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }),
    RUVIA_DB_COLUMN(model_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(points, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } })
);

RUVIA_DB_ENTITY(
    TelemetryFrameEntity,
    "telemetry_frame",
    RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(report_time, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .primary_key_ = true }),
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(layout_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(received_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz }),
    RUVIA_DB_COLUMN(backfill, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(replayable, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .default_expression_ = ruvia::fixed_string{ "false" } }),
    RUVIA_DB_COLUMN(readings, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }),
    RUVIA_DB_COLUMN(quality, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .nullable_ = true }),
    RUVIA_DB_COLUMN(raw_payloads, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .nullable_ = true }),
    RUVIA_DB_COLUMN(raw_packets, std::vector<ruvia::model_bytes>, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::array, .nullable_ = true }),
    RUVIA_DB_COLUMN(packet_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true })
);

RUVIA_DB_ENTITY(
    TelemetryPacketEntity,
    "telemetry_packet",
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(payload, ruvia::model_bytes, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::bytea }),
    RUVIA_DB_COLUMN(device_ids, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb })
);

RUVIA_DB_ENTITY(
    TelemetryStateEntity,
    "telemetry_state",
    RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(epoch, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .default_expression_ = ruvia::fixed_string{ "1" } }),
    RUVIA_DB_COLUMN(latest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'[]'::jsonb" } }),
    RUVIA_DB_COLUMN(anchors, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }),
    RUVIA_DB_COLUMN(recent, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }),
    RUVIA_DB_COLUMN(last_report_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .default_expression_ = ruvia::fixed_string{ "0" } }),
    RUVIA_DB_COLUMN(online_until_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .default_expression_ = ruvia::fixed_string{ "0" } }),
    RUVIA_DB_COLUMN(derived, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }),
    RUVIA_DB_COLUMN(derived_due_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .nullable_ = true }),
    RUVIA_DB_COLUMN(sync_sources, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .nullable_ = true })
);

// device_model 是 device JOIN protocol_config 的只读视图（见 service/config/schema.cpp）；视图列由 PostgreSQL 报告为可空。
RUVIA_DB_ENTITY(
    DeviceModelEntity,
    "device_model",
    RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(protocol, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 20 }),
    RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 64 }),
    RUVIA_DB_COLUMN(config, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .nullable_ = true }),
    RUVIA_DB_COLUMN(remark, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::text, .nullable_ = true }),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(enabled, bool, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::boolean, .nullable_ = true }),
    RUVIA_DB_COLUMN(deleted_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true })
);

RUVIA_DB_ENTITY(
    ExternalIoSourceEntity,
    "device_external_io",
    RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(link_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(protocol_config_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(derived_config, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } })
);

RUVIA_DB_ENTITY(
    ExternalIoBindingEntity,
    "device_external_io_binding",
    RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(point_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }),
    RUVIA_DB_COLUMN(kind, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 2 }),
    RUVIA_DB_COLUMN(channel, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 16 })
);

} // namespace service::device::entities
