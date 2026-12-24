#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "service/common/telemetry/defaults.h"
#include "service/features/collector/dlt645/dlt645.types.h"
#include "service/features/collector/fins/fins.types.h"
#include "service/features/collector/mc/mc.types.h"

namespace service::collector {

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
