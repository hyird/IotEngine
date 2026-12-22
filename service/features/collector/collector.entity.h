#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/message_collector.h"
#include "service/common/message_envelope.h"
#include "service/features/collector/dlt645/dlt645.types.h"
#include "service/features/collector/fins/fins.types.h"
#include "service/features/collector/mc/mc.types.h"

namespace service::collector {

// Compare the generation observed before the SQL snapshot. Even a no-op
// refresh must fence out older reads. Retired generations cannot be reactivated.
inline constexpr std::string_view kActivateRuntimeScript = R"lua(
if (redis.call('GET', KEYS[1]) or '') ~= ARGV[1] then return 0 end
local current = redis.call('GET', KEYS[2])
local score = redis.call('ZSCORE', KEYS[3], ARGV[3])
if not score or (tonumber(score) == 0 and current ~= ARGV[3]) then return 0 end
if current and current ~= ARGV[3] then redis.call('ZADD', KEYS[3], ARGV[4], current) end
redis.call('SET', KEYS[1], ARGV[2])
if current ~= ARGV[3] then redis.call('SET', KEYS[2], ARGV[3]) end
return 1
)lua";

// Mark first, then unlink in bounded batches. A failed unlink leaves the
// generation indexed for recovery, never eligible for publication.
inline constexpr std::string_view kRetireRuntimeScript = R"lua(
if redis.call('GET', KEYS[1]) == ARGV[1] then return 0 end
local score = redis.call('ZSCORE', KEYS[2], ARGV[1])
if not score or tonumber(score) > tonumber(ARGV[2]) then return 0 end
redis.call('ZADD', KEYS[2], 0, ARGV[1])
return 1
)lua";

// Redis 配置快照采用版本化键、动态元素字段和原子发布；Ruvia Redis ORM
// 的固定 Hash 实体不能映射此多键协议。以下类型是实际读写的存储映射。
struct LinkTargetDefinition {
    std::string id;
    std::string name;
    std::string ip;
    std::uint16_t port = 0;
    std::string status;
    std::string mqttConfig = "{}";
    bool operator==(const LinkTargetDefinition&) const = default;
};

struct LinkDefinition {
    bool debugEnabled = false;
    std::string id;
    std::string name;
    std::string mode;
    std::string protocol;
    std::string ip;
    std::uint16_t port = 0;
    std::string status;
    std::vector<LinkTargetDefinition> targets;
    bool operator==(const LinkDefinition&) const = default;
};

struct ElementDefinition {
    std::string configKey;
    std::string id;
    std::string name;
    std::string unit;
    std::string dataType;
    std::string byteOrder;
    std::string registerType;
    std::string mqttField;
    std::int64_t address = 0;
    std::int64_t quantity = 0;
    std::int64_t decimals = -1;
    std::string area;
    std::int64_t dbNumber = 0;
    std::int64_t start = 0;
    std::int64_t startBit = 0;
    std::int64_t size = 0;
    std::string functionCode;
    std::string direction;
    std::string guideHex;
    std::string encoding;
    std::int64_t length = 0;
    std::int64_t digits = 0;
    bool writable = false;
    bool responseElement = false;
    std::string positionMode = "GUIDE";
    std::int64_t byteOffset = 0;
    // 一个 pointId 可以在多个 SL651 函数中出现；Redis Hash 的字段由 occurrence
    // 前缀限定，外部 ID、configKey 与实际 Redis key 保持不变。
    inline static constexpr std::array<std::string_view, 26> kFieldNames{
        "config_key",
        "id",
        "name",
        "unit",
        "data_type",
        "byte_order",
        "register_type",
        "mqtt_field",
        "address",
        "quantity",
        "decimals",
        "writable",
        "area",
        "db_number",
        "start",
        "start_bit",
        "size",
        "function_code",
        "direction",
        "guide_hex",
        "position_mode",
        "byte_offset",
        "encoding",
        "length",
        "digits",
        "response_element"
    };

    [[nodiscard]] std::array<std::string, kFieldNames.size()> fieldValues() const {
        return { configKey.empty() ? id : configKey, id, name, unit, dataType, byteOrder, registerType, mqttField, std::to_string(address), std::to_string(quantity), std::to_string(decimals), writable ? "1" : "0", area, std::to_string(dbNumber), std::to_string(start), std::to_string(startBit), std::to_string(size), functionCode, direction, guideHex, positionMode, std::to_string(byteOffset), encoding, std::to_string(length), std::to_string(digits), responseElement ? "1" : "0" };
    }

    bool operator==(const ElementDefinition&) const = default;
};

struct DeviceDefinition {
    std::string calculationConfig;
    std::string parameters = "{}";
    bool debugEnabled = false;
    std::string id;
    std::string modelId;
    std::string code;
    std::string name;
    std::string linkId;
    std::string linkMode;
    std::string targetId;
    std::string protocol;
    std::string timezone{ service::message::device::kDefaultTimezone };
    std::string sl651ResponseMode = "M1";
    std::int64_t onlineTimeout = 300;
    std::string heartbeatMode = "OFF";
    std::vector<std::uint8_t> heartbeatBytes;
    std::string registrationMode = "OFF";
    std::vector<std::uint8_t> registrationBytes;
    std::string modbusMode;
    std::uint8_t slaveId = 1;
    std::int64_t modbusMergeGap = 100;
    std::int64_t modbusMaxQuantity = 125;
    std::string s7ConnectionMode = "RACK_SLOT";
    std::string s7ConnectionType = "PG";
    std::int64_t s7Rack = 0;
    std::int64_t s7Slot = 1;
    std::string s7LocalTsap = "0100";
    std::string s7RemoteTsap = "0101";
    std::int64_t s7HandshakeTimeoutMs = 5000;
    std::int64_t s7DirectProbeTimeoutMs = 5000;
    std::string s7ProbeMode = "STANDARD";
    mc::Connection mcConnection;
    fins::Connection finsConnection;
    dlt645::Connection dlt645Connection;
    std::int64_t readInterval = 300;
    std::string storagePolicy = "report";
    std::int64_t storageIntervalSeconds = 0;
    std::int64_t commandFastReadDuration = 60;
    std::int64_t commandFastReadInterval = 1;
    std::vector<ElementDefinition> elements;
    bool operator==(const DeviceDefinition&) const = default;
};

} // namespace service::collector
