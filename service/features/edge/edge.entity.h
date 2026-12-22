#pragma once

#include <array>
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
#include <ruvia/decimal_text.h>
#include <ruvia/model_schema.h>

#include "service/common/edge.entity.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"

namespace service::edge::persistence {

using service::common::entities::EdgeDtuEntity;
using service::common::entities::EdgeNodeEntity;
using service::common::entities::EdgeTaskEntity;

// Compare (revision, generation) as decimal strings: Lua loses precision above
// 2^53. The transaction can be overtaken after commit and before this script.
inline constexpr std::string_view kReplaceQueueScript = R"lua(
local incoming, event, generation = ARGV[1], ARGV[2], ARGV[3]
local function newer(a, b)
    return #a > #b or (#a == #b and a > b)
end
local function valid(value)
    return value == '0' or value:match('^[1-9]%d*$')
end
if #ARGV < 5 or #ARGV > 517 or not incoming:match('^[1-9]%d*$') or #event ~= 36
   or not valid(generation) then return redis.error_reply('invalid edge configuration') end
local current = redis.call('GET', KEYS[2]) or ''
if not current:match('^[1-9]%d*$') then current = '' end
if newer(current, incoming) then return -1 end
local delivered = redis.call('GET', KEYS[3])
local previous = redis.call('GET', KEYS[4]) or '0'
if not valid(previous) then return redis.error_reply('invalid edge configuration generation') end
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'list' then return redis.error_reply('invalid edge configuration queue') end
if current == incoming then
    if newer(previous, generation) then return -1 end
    if previous == generation or delivered == event then return redis.call('LLEN', KEYS[1]) end
end
redis.call('DEL', KEYS[1])
local count = redis.call('RPUSH', KEYS[1], unpack(ARGV, 4))
redis.call('EXPIRE', KEYS[1], 604800)
redis.call('SETEX', KEYS[2], 604800, incoming)
redis.call('SETEX', KEYS[3], 604800, event)
redis.call('SETEX', KEYS[4], 604800, generation)
return count
)lua";

RUVIA_DB_ENTITY(
    EdgeConfigRevisionEntity,
    "edge_config_revision",
    RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }),
    RUVIA_DB_COLUMN(revision, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .primary_key_ = true }),
    RUVIA_DB_COLUMN(sha256, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 64 }),
    RUVIA_DB_COLUMN(item_count, std::int32_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::integer }),
    RUVIA_DB_COLUMN(status, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 20, .default_expression_ = ruvia::fixed_string{ "'pending'::character varying" } }),
    RUVIA_DB_COLUMN(message, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .length_ = 256, .default_expression_ = ruvia::fixed_string{ "''::character varying" } }),
    RUVIA_DB_COLUMN(created_by, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .nullable_ = true }),
    RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }),
    RUVIA_DB_COLUMN(completed_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .nullable_ = true }),
    RUVIA_DB_COLUMN(empty_snapshot, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb, .nullable_ = true }),
    RUVIA_DB_COLUMN(delivery_generation, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int, .default_expression_ = ruvia::fixed_string{ "0" } })
);

RUVIA_DB_ENTITY(AcquisitionCalculationEntity, "edge_acquisition_calculation", RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(record_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid }), RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(state, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }));

RUVIA_DB_ENTITY(AcquisitionSampleEntity, "edge_acquisition_sample", RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(device_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(record_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(observed_at_ms, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }));

RUVIA_DB_ENTITY(EdgeAcquisitionSnapshotEntity, "edge_acquisition_snapshot", RUVIA_DB_COLUMN(node_id, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::uuid, .primary_key_ = true }), RUVIA_DB_COLUMN(digest, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::varchar, .primary_key_ = true, .length_ = 64 }), RUVIA_DB_COLUMN(revision, std::int64_t, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::big_int }), RUVIA_DB_COLUMN(payload, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::jsonb }), RUVIA_DB_COLUMN(created_at, std::string, ruvia::db_column_options{ .data_type_ = ruvia::db_data_type::timestamp_tz, .default_expression_ = ruvia::fixed_string{ "now()" } }));

RUVIA_DB_PROJECTION(
    DesiredConfiguration,
    RUVIA_DB_COLUMN(desired_revision, std::uint64_t),
    RUVIA_DB_COLUMN(state, std::string),
    RUVIA_DB_COLUMN(message, std::string),
    RUVIA_DB_COLUMN(stale_snapshot, bool),
    RUVIA_DB_COLUMN(has_snapshot, bool),
    RUVIA_DB_COLUMN(delivery_generation, std::int64_t, ruvia::db_column_options{ .nullable_ = true }),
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
    ruvia::append_decimal(output, value.size());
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
    std::array<char, ruvia::max_decimal_size> digits;
    appendField(output, ruvia::format_decimal(digits, device.onlineWindowMs));
    appendField(output, ruvia::format_decimal(digits, device.storageIntervalSeconds));
    return output;
}

inline std::optional<std::string_view> takeField(std::string_view value, std::size_t& offset) noexcept {
    const auto colon = value.find(':', offset);
    if (colon == std::string_view::npos) {
        return std::nullopt;
    }
    const auto size = ruvia::parse_integer<std::size_t>(value.substr(offset, colon - offset));
    const auto begin = colon + 1;
    if (!size || *size > value.size() - begin) {
        return std::nullopt;
    }
    offset = begin + *size;
    return value.substr(begin, *size);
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
        storageInterval = field ? ruvia::parse_integer<std::int64_t>(*field) : std::nullopt;
    }
    const auto online = ruvia::parse_integer<std::int64_t>(*onlineWindowMs);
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
