#pragma once

#include <charconv>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <ruvia/db_entity.h>
#include <ruvia/model_schema.h>

#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"

namespace service::edge::persistence {

// Redis ORM does not expose its encoded physical key for a fenced Lua write.
// This fixed-key JSON mapping is used by GET and the atomic compare-and-publish.
RUVIA_MODEL(IoStateEntity, RUVIA_OPTIONAL_FIELD(sequence, ruvia::string), RUVIA_REQUIRED_FIELD(node_id, ruvia::string), RUVIA_REQUIRED_FIELD(session, ruvia::string), RUVIA_REQUIRED_FIELD(observed_at_ms, std::int64_t), RUVIA_REQUIRED_FIELD(snapshot, ruvia::string));

inline constexpr std::string_view kSaveIoStateScript = R"lua(
if redis.call('GET',KEYS[2]) ~= ARGV[2] then return 0 end
local previous=redis.call('GET',KEYS[1])
if previous then
 local old=cjson.decode(previous)
 if old.session == ARGV[2] then
  local sequence=old.sequence
  if sequence and (#sequence > #ARGV[6] or (#sequence == #ARGV[6] and sequence >= ARGV[6])) then return 0 end
  if old.snapshot == ARGV[4] then redis.call('SET',KEYS[1],ARGV[5]); return 0 end
 end
end
redis.call('SET',KEYS[1],ARGV[5])
redis.call('PUBLISH',KEYS[3],ARGV[1])
return 1
)lua";

RUVIA_DB_ENTITY(
    EdgeDtuEntity,
    "edge_dtu",
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(channel_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(config, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }),
    RUVIA_DB_COLUMN(wire_hex, std::string),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } })
);

RUVIA_DB_ENTITY(EdgeConfigRevisionEntity, "edge_config_revision", RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(revision, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .primary_key_ = true }), RUVIA_DB_COLUMN(sha256, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }), RUVIA_DB_COLUMN(item_count, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer }), RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20, .default_expression_ = ruvia::fixed_string{ "'pending'::character varying" } }), RUVIA_DB_COLUMN(message, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 256, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }), RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(completed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }));

RUVIA_DB_ENTITY(AcquisitionCalculationEntity, "edge_acquisition_calculation", RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(record_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(state, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }));

RUVIA_DB_ENTITY(AcquisitionSampleEntity, "edge_acquisition_sample", RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(record_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }));

RUVIA_DB_ENTITY(EdgeAcquisitionSnapshotEntity, "edge_acquisition_snapshot", RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(revision, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_ENTITY(EdgeNodeEntity, "edge_node", RUVIA_DB_COLUMN(sort_order, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "0" } }), RUVIA_DB_COLUMN(id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(platform_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(imei, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 15 }), RUVIA_DB_COLUMN(name, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .nullable_ = true, .length_ = 100 }), RUVIA_DB_COLUMN(model, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 128, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }), RUVIA_DB_COLUMN(software_version, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 32, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }), RUVIA_DB_COLUMN(hostname, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }), RUVIA_DB_COLUMN(architecture, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 32, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }), RUVIA_DB_COLUMN(openwrt_release, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }), RUVIA_DB_COLUMN(enrollment_status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20, .default_expression_ = ruvia::fixed_string{ "'pending'::character varying" } }), RUVIA_DB_COLUMN(last_seen_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(approved_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }), RUVIA_DB_COLUMN(approved_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(updated_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }), RUVIA_DB_COLUMN(network_config_version, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer, .default_expression_ = ruvia::fixed_string{ "0" } }), RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{\"log\": {\"level\": \"info\"}, \"config\": {\"state\": \"idle\", \"message\": \"\", \"activeVersion\": 0, \"desiredVersion\": 0}, \"outbox\": {\"bytes\": 0, \"records\": 0}}'::jsonb" } }), RUVIA_DB_COLUMN(capability, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }), RUVIA_DB_COLUMN(mobile, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .default_expression_ = ruvia::fixed_string{ "'{}'::jsonb" } }), RUVIA_DB_COLUMN(group_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }));

RUVIA_DB_PROJECTION(
    DesiredConfiguration,
    RUVIA_DB_COLUMN(desired_revision, std::uint64_t),
    RUVIA_DB_COLUMN(state, std::string),
    RUVIA_DB_COLUMN(message, std::string),
    RUVIA_DB_COLUMN(stale_snapshot, bool, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(has_snapshot, bool),
    RUVIA_DB_COLUMN(active_revision, std::uint64_t)
);

RUVIA_DB_PROJECTION(DebugLink, RUVIA_DB_COLUMN(debug_enabled, bool), RUVIA_DB_COLUMN(node_name, std::string, ruvia::db_column_options{ .nullable_ = true }));

RUVIA_DB_PROJECTION(
    CatalogEntry,
    RUVIA_DB_COLUMN(node_id, std::string),
    RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(link_id, std::string, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(device_code, std::string, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(protocol, std::string, ruvia::db_column_options{ .nullable_ = true }),
    RUVIA_DB_COLUMN(storage_policy, std::string),
    RUVIA_DB_COLUMN(online_timeout, std::string),
    RUVIA_DB_COLUMN(storage_interval, std::string)
);

} // namespace service::edge::persistence

namespace service::edge::metadata {

// Redis Hash 以设备 ID 为动态字段，值为长度前缀字段的记录；storageIntervalSeconds 为末尾追加字段，
// 升级前写入的五字段记录按 0（不限）解码。
// Ruvia Redis ORM 的固定字段与键前缀不能表达此现有映射；整节点替换
// 仍由 service 中的 DEL/HSET 原子 Lua 执行，避免部分目录可见。
struct Device final {
    std::string linkId;
    std::string deviceCode;
    std::string protocol;
    std::string storagePolicy{ "report" };
    std::int64_t onlineWindowMs{ 300000 };
    std::int64_t storageIntervalSeconds{ 0 };
};

using NodeSnapshot = std::unordered_map<std::string, Device>;
using Catalog = std::unordered_map<std::string, NodeSnapshot>;

inline void appendField(std::string& output, std::string_view value) {
    output += std::to_string(value.size());
    output.push_back(':');
    output.append(value);
}

inline std::string encode(const Device& device) {
    std::string output;
    output.reserve(device.linkId.size() + device.deviceCode.size() + device.protocol.size() + 48);
    appendField(output, device.linkId);
    appendField(output, device.deviceCode);
    appendField(output, device.protocol);
    appendField(output, device.storagePolicy);
    appendField(output, std::to_string(device.onlineWindowMs));
    appendField(output, std::to_string(device.storageIntervalSeconds));
    return output;
}

inline std::optional<std::string_view> takeField(std::string_view value, std::size_t& offset) noexcept {
    const auto colon = value.find(':', offset);
    if (colon == std::string_view::npos) {
        return std::nullopt;
    }
    std::size_t size{};
    const auto [end, error] =
        std::from_chars(value.data() + offset, value.data() + colon, size);
    if (error != std::errc{} || end != value.data() + colon || size > value.size() - colon - 1) {
        return std::nullopt;
    }
    const auto begin = colon + 1;
    offset = begin + size;
    return value.substr(begin, size);
}

inline std::optional<std::int64_t> integer(std::string_view value) noexcept {
    std::int64_t result{};
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), result);
    if (error != std::errc{} || end != value.data() + value.size()) {
        return std::nullopt;
    }
    return result;
}

inline bool validStoragePolicy(std::string_view value) noexcept {
    return value == "report" || value == "change";
}

inline std::optional<Device> decode(std::string_view value) {
    std::size_t offset{};
    const auto linkId = takeField(value, offset);
    const auto deviceCode = takeField(value, offset);
    const auto protocol = takeField(value, offset);
    const auto storagePolicy = takeField(value, offset);
    const auto onlineWindowMs = takeField(value, offset);
    if (!linkId || !deviceCode || !protocol || !storagePolicy || !onlineWindowMs) {
        return std::nullopt;
    }
    std::optional<std::int64_t> storageInterval = 0;
    if (offset != value.size()) {
        const auto field = takeField(value, offset);
        storageInterval = field ? integer(*field) : std::nullopt;
    }
    const auto online = integer(*onlineWindowMs);
    if (offset != value.size() || !validStoragePolicy(*storagePolicy) || !online || *online < 1000 || !storageInterval ||
        *storageInterval < 0 || *storageInterval > service::message::kStorageIntervalSecondsMaximum) {
        return std::nullopt;
    }
    return Device{ std::string(*linkId), std::string(*deviceCode), std::string(*protocol), std::string(*storagePolicy), *online, *storageInterval };
}

// Replaces one node hash atomically so readers never observe a partial catalog.
inline constexpr std::string_view kStoreNodeScript = R"lua(
redis.call('DEL', KEYS[1])
for index = 1, #ARGV, 2 do
  redis.call('HSET', KEYS[1], ARGV[index], ARGV[index + 1])
end
return #ARGV / 2
)lua";

// HSET field/value pairs of kStoreNodeScript for one node snapshot.
inline std::vector<std::string> storeArguments(const NodeSnapshot& snapshot) {
    std::vector<std::string> arguments;
    arguments.reserve(snapshot.size() * 2);
    for (const auto& [deviceId, device] : snapshot) {
        arguments.push_back(deviceId);
        arguments.push_back(encode(device));
    }
    return arguments;
}

} // namespace service::edge::metadata
