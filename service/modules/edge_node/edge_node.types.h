#pragma once

#include <any>
#include <cctype>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include <ruvia/channel.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>
#include <ruvia/model_json.h>

#include "service/common/message_edge.h"
#include "service/common/uuid.h"

namespace service::edge_node {

struct FirmwareStorageConfig final {
    const std::filesystem::path directory;
};

inline constexpr auto kDefaultDtu = RUVIA_DEFAULT(false){};
inline constexpr auto kDefaultIo = RUVIA_DEFAULT(false){};
inline constexpr auto kDefaultLogs = RUVIA_DEFAULT(false){};
inline constexpr auto kDefaultVpn = RUVIA_DEFAULT(false){};
inline constexpr auto kDefaultPage = RUVIA_DEFAULT(1){};
inline constexpr auto kDefaultPageSize = RUVIA_DEFAULT(20){};
inline constexpr auto kDefaultSortOrder = RUVIA_DEFAULT(0){};
inline constexpr auto kDefaultBridge = RUVIA_DEFAULT(false){};
inline constexpr auto kDefaultPrefixLength = RUVIA_DEFAULT(0){};
inline constexpr auto kDefaultRollbackTimeoutSec = RUVIA_DEFAULT(60){};
inline constexpr auto kDefaultKeepSettings = RUVIA_DEFAULT(true){};
inline constexpr std::int64_t kDefaultLogsLimit{ 48 };
inline constexpr auto kDefaultLimit = RUVIA_DEFAULT(kDefaultLogsLimit){};

inline bool isUciSectionName(const ruvia::string& value) {
    const auto text = value.view();
    if (text.empty() || text.size() > 15) {
        return false;
    }
    for (const unsigned char character : text) {
        if (!std::isalnum(character) && character != '_') {
            return false;
        }
    }
    return true;
}

inline bool isOptionalNetworkDevice(const ruvia::string& value) {
    const auto text = value.view();
    if (text.size() > 32) {
        return false;
    }
    for (const unsigned char character : text) {
        if (!std::isalnum(character) && character != '_' && character != '-' &&
            character != '.' && character != ':') {
            return false;
        }
    }
    return true;
}

inline bool isEdgeGroupFilter(const ruvia::string& value) {
    return value.view() == "ungrouped" || service::common::isOptionalUuidField(value);
}

RUVIA_MODEL(DebugAuthenticationBody, RUVIA_REQUIRED_FIELD(token, ruvia::string, RUVIA_MIN_BYTES(1, "令牌不能为空")));

RUVIA_MODEL(EdgeEventsQuery, RUVIA_OPTIONAL_FIELD(io, bool, decltype(kDefaultIo)), RUVIA_OPTIONAL_FIELD(dtu, bool, decltype(kDefaultDtu)), RUVIA_OPTIONAL_FIELD(nodeId, ruvia::string, RUVIA_UUID("nodeId 必须是 UUID")), RUVIA_OPTIONAL_FIELD(logs, bool, decltype(kDefaultLogs)), RUVIA_OPTIONAL_FIELD(vpn, bool, decltype(kDefaultVpn)));
RUVIA_MODEL(EdgeSessionParams, RUVIA_REQUIRED_FIELD(sessionId, ruvia::string, RUVIA_UUID("sessionId 必须是 UUID")));
RUVIA_MODEL(EdgeEventsScopeBody,
    RUVIA_OPTIONAL_FIELD(io, bool, RUVIA_NULLABLE),
    RUVIA_OPTIONAL_FIELD(dtu, bool, RUVIA_NULLABLE),
    RUVIA_OPTIONAL_FIELD(nodeId, ruvia::string, RUVIA_NULLABLE, RUVIA_UUID("nodeId 必须是 UUID")),
    RUVIA_OPTIONAL_FIELD(logs, bool, RUVIA_NULLABLE),
    RUVIA_OPTIONAL_FIELD(vpn, bool, RUVIA_NULLABLE),
    RUVIA_OPTIONAL_FIELD(limit, std::int64_t, RUVIA_NULLABLE, RUVIA_MIN(1, "日志条数必须在 1 - 48 之间"), RUVIA_MAX(48, "日志条数必须在 1 - 48 之间")),
    RUVIA_OPTIONAL_FIELD(level, ruvia::string, RUVIA_NULLABLE, RUVIA_ONE_OF("日志级别无效", "debug", "info", "warn", "error")),
    RUVIA_OPTIONAL_FIELD(source, ruvia::string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(16, "日志来源不能超过 16 个字符")));

RUVIA_MODEL(EdgeListQuery, RUVIA_OPTIONAL_FIELD(page, std::int64_t, decltype(kDefaultPage), RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t, decltype(kDefaultPageSize), RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(keyword, ruvia::string), RUVIA_OPTIONAL_FIELD(status, ruvia::string, RUVIA_ONE_OF("注册状态无效", "pending", "approved")), RUVIA_OPTIONAL_FIELD_NAME("groupId", groupId, ruvia::string, RUVIA_CUSTOM(isEdgeGroupFilter, "节点分组筛选无效")));

RUVIA_MODEL(EdgeIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_UUID("id 必须是 UUID")));

RUVIA_MODEL(EnrollmentBody, RUVIA_REQUIRED_FIELD(status, ruvia::string, RUVIA_ONE_OF("注册状态无效", "approved")), RUVIA_OPTIONAL_FIELD(name, ruvia::string, RUVIA_MAX_BYTES(100, "节点名称不能超过 100 个字符")));

RUVIA_MODEL(NodeNameBody, RUVIA_REQUIRED_FIELD(name, ruvia::string, RUVIA_MAX_BYTES(100, "节点名称不能超过 100 个字符")));
RUVIA_MODEL(ReorderNodesBody, RUVIA_REQUIRED_FIELD(nodeIds, ruvia::array<ruvia::string>, RUVIA_MIN(1, "请至少选择一个节点"), RUVIA_MAX(1000, "单次最多排序 1000 个节点")));

RUVIA_MODEL(NodeGroupBody, RUVIA_OPTIONAL_FIELD_NAME("groupId", groupId, ruvia::string, RUVIA_CUSTOM(service::common::isOptionalUuidField, "节点分组 ID 无效")));

RUVIA_MODEL(EdgeGroupBody, RUVIA_REQUIRED_FIELD(name, ruvia::string, RUVIA_MIN_BYTES(1, "分组名称不能为空"), RUVIA_MAX_BYTES(100, "分组名称不能超过 100 个字符")), RUVIA_OPTIONAL_FIELD_NAME("parentId", parentId, ruvia::string, RUVIA_CUSTOM(service::common::isOptionalUuidField, "上级分组 ID 无效")), RUVIA_OPTIONAL_FIELD(status, ruvia::string, RUVIA_ONE_OF("分组状态无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD_NAME("sortOrder", sortOrder, std::int64_t, decltype(kDefaultSortOrder), RUVIA_MIN(0, "分组排序不能小于 0")), RUVIA_OPTIONAL_FIELD(remark, ruvia::string, RUVIA_MAX_BYTES(500, "分组备注不能超过 500 个字符")));

RUVIA_MODEL(NetworkInterfaceBody, RUVIA_REQUIRED_FIELD(operation, ruvia::string, RUVIA_ONE_OF("网络操作无效", "upsert", "delete")), RUVIA_REQUIRED_FIELD(name, ruvia::string, RUVIA_CUSTOM(isUciSectionName, "逻辑接口名称只能包含字母、数字和下划线")), RUVIA_OPTIONAL_FIELD_NAME("previousName", previousName, ruvia::string, RUVIA_CUSTOM(isUciSectionName, "原逻辑接口名称只能包含字母、数字和下划线")), RUVIA_OPTIONAL_FIELD(mode, ruvia::string, RUVIA_ONE_OF("地址协议无效", "dhcp", "static")), RUVIA_OPTIONAL_FIELD(device, ruvia::string, RUVIA_CUSTOM(isOptionalNetworkDevice, "设备名称包含非法字符")), RUVIA_OPTIONAL_FIELD(bridge, bool, decltype(kDefaultBridge)), RUVIA_OPTIONAL_FIELD_NAME("bridgePorts", bridgePorts, ruvia::array<ruvia::string>, RUVIA_MAX(8, "网桥最多包含 8 个成员")), RUVIA_OPTIONAL_FIELD(ip, ruvia::string, RUVIA_MAX_BYTES(15, "IPv4 地址格式无效")), RUVIA_OPTIONAL_FIELD_NAME("prefixLength", prefixLength, std::int64_t, decltype(kDefaultPrefixLength), RUVIA_MIN(0, "IPv4 前缀必须在 0 - 30 之间"), RUVIA_MAX(30, "IPv4 前缀必须在 0 - 30 之间")), RUVIA_OPTIONAL_FIELD(gateway, ruvia::string, RUVIA_MAX_BYTES(15, "网关格式无效")), RUVIA_OPTIONAL_FIELD(dhcpServer, bool));

inline constexpr auto kDefaultGatewayPageSize = RUVIA_DEFAULT(8){};
inline constexpr auto kDefaultGatewayUnitId = RUVIA_DEFAULT(1){};
RUVIA_MODEL(ModbusGatewayPointsQuery, RUVIA_OPTIONAL_FIELD(page, std::int64_t, decltype(kDefaultPage), RUVIA_MIN(1, "页码无效"), RUVIA_MAX(536870911, "页码无效")), RUVIA_OPTIONAL_FIELD(pageSize, std::int64_t, decltype(kDefaultGatewayPageSize), RUVIA_MIN(1, "每页至少 1 项"), RUVIA_MAX(8, "每页最多 8 项")));
RUVIA_MODEL(ModbusGatewayPointDto, RUVIA_REQUIRED_FIELD(deviceId, ruvia::string), RUVIA_REQUIRED_FIELD(elementId, ruvia::string), RUVIA_REQUIRED_FIELD(name, ruvia::string), RUVIA_REQUIRED_FIELD(unit, ruvia::string), RUVIA_REQUIRED_FIELD(deviceName, ruvia::string), RUVIA_REQUIRED_FIELD(sourceProtocol, ruvia::string), RUVIA_REQUIRED_FIELD(sourceType, ruvia::string), RUVIA_REQUIRED_FIELD(hasMapping, bool), RUVIA_REQUIRED_FIELD(state, ruvia::string), RUVIA_REQUIRED_FIELD(address, std::int64_t), RUVIA_REQUIRED_FIELD(words, std::int64_t), RUVIA_REQUIRED_FIELD(valueType, std::int64_t), RUVIA_REQUIRED_FIELD(quality, std::int64_t), RUVIA_REQUIRED_FIELD(observedAtMs, std::int64_t), RUVIA_REQUIRED_FIELD(value, ruvia::string), RUVIA_REQUIRED_FIELD(byteOrder, ruvia::string), RUVIA_REQUIRED_FIELD(writable, bool), RUVIA_REQUIRED_FIELD(sourceAddress, ruvia::string), RUVIA_REQUIRED_FIELD(registerType, ruvia::string), RUVIA_REQUIRED_FIELD(valueAddress, std::int64_t), RUVIA_REQUIRED_FIELD(valueWords, std::int64_t));
RUVIA_MODEL(ModbusGatewayPointsDto, RUVIA_REQUIRED_FIELD(list, ruvia::boxed_array<ModbusGatewayPointDto>), RUVIA_REQUIRED_FIELD(total, std::int64_t), RUVIA_REQUIRED_FIELD(page, std::int64_t), RUVIA_REQUIRED_FIELD(pageSize, std::int64_t), RUVIA_REQUIRED_FIELD(mappingDigest, ruvia::string), RUVIA_REQUIRED_FIELD(orderSupported, bool));

RUVIA_MODEL(ModbusGatewayOrderBody, RUVIA_REQUIRED_FIELD(expectedDigest, ruvia::string, RUVIA_MIN_BYTES(64, "映射版本无效"), RUVIA_MAX_BYTES(64, "映射版本无效")), RUVIA_REQUIRED_FIELD(addresses, ruvia::array<std::int64_t>, RUVIA_MIN(2, "至少两个点位才能排序"), RUVIA_MAX(6553, "排序点位过多")));

RUVIA_MODEL(ModbusGatewayBody, RUVIA_REQUIRED_FIELD(enabled, bool), RUVIA_REQUIRED_FIELD(port, std::int64_t, RUVIA_MIN(1, "端口必须在 1 - 65535 之间"), RUVIA_MAX(65535, "端口必须在 1 - 65535 之间")), RUVIA_REQUIRED_FIELD(interfaceName, ruvia::string, RUVIA_CUSTOM(isUciSectionName, "请选择有效的 OpenWrt 逻辑接口")), RUVIA_OPTIONAL_FIELD(unitId, std::int64_t, decltype(kDefaultGatewayUnitId), RUVIA_MIN(1, "从站 ID 必须在 1 - 247 之间"), RUVIA_MAX(247, "从站 ID 必须在 1 - 247 之间")));

inline bool isSwitchModePreset(bool enabled) {
    return enabled;
}

RUVIA_MODEL(NetworkBody,
    RUVIA_REQUIRED_FIELD(interfaces, ruvia::array<NetworkInterfaceBody>, RUVIA_MAX(8, "单次最多配置 8 个逻辑接口")),
    RUVIA_OPTIONAL_FIELD(rollbackTimeoutSec, std::int64_t, decltype(kDefaultRollbackTimeoutSec), RUVIA_MIN(30, "回滚等待时间必须在 30 - 300 秒之间"), RUVIA_MAX(300, "回滚等待时间必须在 30 - 300 秒之间")),
    RUVIA_OPTIONAL_FIELD(uplinkPreference, ruvia::string, RUVIA_ONE_OF("上行优先级无效", "4g_first", "wired_first")),
    RUVIA_OPTIONAL_FIELD(switchMode, bool, RUVIA_CUSTOM(isSwitchModePreset, "交换机模式只能设为 true")));

RUVIA_MODEL(FirmwareUploadBody, RUVIA_REQUIRED_FIELD_NAME("fileName", fileName, ruvia::string, RUVIA_MIN_BYTES(1, "固件文件名不能为空"), RUVIA_MAX_BYTES(255, "固件文件名过长")), RUVIA_REQUIRED_FIELD_NAME("sizeBytes", sizeBytes, std::int64_t, RUVIA_MIN(1, "固件文件不能为空"), RUVIA_MAX(134217728, "固件不能超过 128 MiB")), RUVIA_OPTIONAL_FIELD_NAME("keepSettings", keepSettings, bool, decltype(kDefaultKeepSettings)));
RUVIA_MODEL(FirmwareReuseBody, RUVIA_REQUIRED_FIELD(sha256, ruvia::string, RUVIA_MIN_BYTES(64, "固件摘要无效"), RUVIA_MAX_BYTES(64, "固件摘要无效")), RUVIA_REQUIRED_FIELD_NAME("sizeBytes", sizeBytes, std::int64_t, RUVIA_MIN(1, "固件文件不能为空"), RUVIA_MAX(134217728, "固件不能超过 128 MiB")), RUVIA_OPTIONAL_FIELD_NAME("keepSettings", keepSettings, bool, decltype(kDefaultKeepSettings)));
RUVIA_MODEL(FirmwareReuseResult, RUVIA_OPTIONAL_FIELD(reused, bool));

RUVIA_MODEL(LogsQuery, RUVIA_OPTIONAL_FIELD(limit, std::int64_t, decltype(kDefaultLimit), RUVIA_MIN(1, "日志条数必须在 1 - 48 之间"), RUVIA_MAX(48, "日志条数必须在 1 - 48 之间")), RUVIA_OPTIONAL_FIELD(level, ruvia::string, RUVIA_ONE_OF("日志级别无效", "debug", "info", "warn", "error")), RUVIA_OPTIONAL_FIELD(source, ruvia::string, RUVIA_MAX_BYTES(16, "日志来源不能超过 16 个字符")));

RUVIA_MODEL(DtuChannelBody, RUVIA_REQUIRED_FIELD(channelId, ruvia::string, RUVIA_UUID("通道 ID 无效")), RUVIA_REQUIRED_FIELD(name, ruvia::string, RUVIA_MIN_BYTES(1, "请输入通道名称"), RUVIA_MAX_BYTES(100, "通道名称过长")), RUVIA_REQUIRED_FIELD(enabled, bool), RUVIA_REQUIRED_FIELD(southMode, ruvia::string, RUVIA_ONE_OF("南向模式无效", "serial", "tcp_client", "tcp_server")), RUVIA_OPTIONAL_FIELD(southHost, ruvia::string, RUVIA_MAX_BYTES(253, "南向地址过长")), RUVIA_OPTIONAL_FIELD(southPort, std::int64_t, RUVIA_MIN(1, "端口无效"), RUVIA_MAX(65535, "端口无效")), RUVIA_REQUIRED_FIELD(northHost, ruvia::string, RUVIA_MIN_BYTES(1, "请输入北向服务器"), RUVIA_MAX_BYTES(253, "服务器地址过长")), RUVIA_REQUIRED_FIELD(northPort, std::int64_t, RUVIA_MIN(1, "端口无效"), RUVIA_MAX(65535, "端口无效")), RUVIA_OPTIONAL_FIELD(serialPath, ruvia::string, RUVIA_MAX_BYTES(96, "串口路径过长")), RUVIA_OPTIONAL_FIELD(baudRate, std::int64_t), RUVIA_OPTIONAL_FIELD(dataBits, std::int64_t), RUVIA_OPTIONAL_FIELD(stopBits, std::int64_t), RUVIA_OPTIONAL_FIELD(parity, ruvia::string), RUVIA_OPTIONAL_FIELD(rs485, bool), RUVIA_REQUIRED_FIELD(maxClients, std::int64_t, RUVIA_MIN(1, "客户端数至少为 1"), RUVIA_MAX(16, "最多 16 个客户端")), RUVIA_REQUIRED_FIELD(queueBytes, std::int64_t, RUVIA_MIN(4096, "缓冲至少 4096 字节"), RUVIA_MAX(65536, "缓冲最多 65536 字节")), RUVIA_REQUIRED_FIELD(serialFrameMs, std::int64_t, RUVIA_MIN(0, "组帧间隔无效"), RUVIA_MAX(1000, "组帧间隔最多 1000 ms")), RUVIA_OPTIONAL_FIELD(uplinkOnly, bool), RUVIA_OPTIONAL_FIELD(registrationHex, ruvia::string, RUVIA_MAX_BYTES(512, "注册包最多 256 字节")), RUVIA_OPTIONAL_FIELD(debugEnabled, bool), RUVIA_OPTIONAL_FIELD(heartbeatHex, ruvia::string, RUVIA_MAX_BYTES(512, "心跳包最多 256 字节")), RUVIA_OPTIONAL_FIELD(heartbeatIntervalSec, std::int64_t, RUVIA_MIN(0, "心跳间隔无效"), RUVIA_MAX(86400, "心跳间隔最多 86400 秒")));
RUVIA_MODEL(DtuChannelParams, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_UUID("节点 ID 无效")), RUVIA_REQUIRED_FIELD(channelId, ruvia::string, RUVIA_UUID("通道 ID 无效")));

RUVIA_MODEL(LogLevelBody, RUVIA_REQUIRED_FIELD(level, ruvia::string, RUVIA_ONE_OF("日志级别无效", "silent", "debug", "info", "warn", "error")));

RUVIA_MODEL(InterfaceDto, RUVIA_OPTIONAL_FIELD(name, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("displayName", displayName, ruvia::string), RUVIA_OPTIONAL_FIELD(mac, ruvia::string), RUVIA_OPTIONAL_FIELD(up, bool), RUVIA_OPTIONAL_FIELD(bridge, bool), RUVIA_OPTIONAL_FIELD(ipv4, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("prefixLength", prefixLength, std::int64_t), RUVIA_OPTIONAL_FIELD(gateway, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("bridgePorts", bridgePorts, ruvia::boxed_array<ruvia::string>));

RUVIA_MODEL(NetworkDto, RUVIA_OPTIONAL_FIELD(name, ruvia::string), RUVIA_OPTIONAL_FIELD(mode, ruvia::string), RUVIA_OPTIONAL_FIELD(device, ruvia::string), RUVIA_OPTIONAL_FIELD(up, bool), RUVIA_OPTIONAL_FIELD(bridge, bool), RUVIA_OPTIONAL_FIELD_NAME("bridgePorts", bridgePorts, ruvia::boxed_array<ruvia::string>), RUVIA_OPTIONAL_FIELD(ipv4, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("prefixLength", prefixLength, std::int64_t), RUVIA_OPTIONAL_FIELD(gateway, ruvia::string), RUVIA_OPTIONAL_FIELD(dhcpServer, bool));

RUVIA_MODEL(SerialDto, RUVIA_OPTIONAL_FIELD(path, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("displayName", displayName, ruvia::string), RUVIA_OPTIONAL_FIELD(available, bool), RUVIA_OPTIONAL_FIELD(rs485, bool));

RUVIA_MODEL(ConfigStatusDto, RUVIA_OPTIONAL_FIELD_NAME("activeVersion", activeVersion, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("desiredVersion", desiredVersion, std::int64_t), RUVIA_OPTIONAL_FIELD(state, ruvia::string), RUVIA_OPTIONAL_FIELD(message, ruvia::string));

RUVIA_MODEL(OutboxStatusDto, RUVIA_OPTIONAL_FIELD(records, std::int64_t), RUVIA_OPTIONAL_FIELD(bytes, std::int64_t));

RUVIA_MODEL(TcpTrafficDto, RUVIA_OPTIONAL_FIELD(uploadBytes, ruvia::string), RUVIA_OPTIONAL_FIELD(downloadBytes, ruvia::string), RUVIA_OPTIONAL_FIELD(intervalMs, ruvia::string), RUVIA_OPTIONAL_FIELD(sampleId, ruvia::string), RUVIA_OPTIONAL_FIELD(month, ruvia::string), RUVIA_OPTIONAL_FIELD(monthlyUploadBytes, ruvia::string), RUVIA_OPTIONAL_FIELD(monthlyDownloadBytes, ruvia::string), RUVIA_OPTIONAL_FIELD(day, ruvia::string), RUVIA_OPTIONAL_FIELD(dailyUploadBytes, ruvia::string), RUVIA_OPTIONAL_FIELD(dailyDownloadBytes, ruvia::string));

RUVIA_MODEL(LogStatusDto, RUVIA_OPTIONAL_FIELD(level, ruvia::string));

RUVIA_MODEL(NodeStatusDto, RUVIA_OPTIONAL_FIELD(online, bool), RUVIA_OPTIONAL_FIELD_NAME("lastSeenAt", lastSeenAt, ruvia::string), RUVIA_OPTIONAL_FIELD(config, ConfigStatusDto), RUVIA_OPTIONAL_FIELD(outbox, OutboxStatusDto), RUVIA_OPTIONAL_FIELD(log, LogStatusDto), RUVIA_OPTIONAL_FIELD(tcpTraffic, TcpTrafficDto), RUVIA_OPTIONAL_FIELD(vpnTraffic, TcpTrafficDto));

RUVIA_MODEL(VpnCapabilityDto, RUVIA_OPTIONAL_FIELD_NAME("supportsVpn", supportsVpn, bool), RUVIA_OPTIONAL_FIELD_NAME("wireguardVersion", wireguardVersion, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("agentVersion", agentVersion, ruvia::string), RUVIA_OPTIONAL_FIELD(publicKey, ruvia::string));

RUVIA_MODEL(ExternalIoChannelDto, RUVIA_OPTIONAL_FIELD(channel, ruvia::string), RUVIA_OPTIONAL_FIELD(kind, ruvia::string), RUVIA_OPTIONAL_FIELD(available, bool), RUVIA_OPTIONAL_FIELD(controllable, bool));
RUVIA_MODEL(ExternalIoCapabilityDto, RUVIA_OPTIONAL_FIELD(supported, bool), RUVIA_OPTIONAL_FIELD(channels, ruvia::array<ExternalIoChannelDto>));
RUVIA_MODEL(CapabilityDto, RUVIA_OPTIONAL_FIELD(derivedOutputTypes, bool), RUVIA_OPTIONAL_FIELD(modbusGatewayConfig, bool), RUVIA_OPTIONAL_FIELD(protocols, ruvia::array<ruvia::string>), RUVIA_OPTIONAL_FIELD(nodeIoControl, bool), RUVIA_OPTIONAL_FIELD(serialDebug, bool), RUVIA_OPTIONAL_FIELD_NAME("networkConfig", networkConfig, bool), RUVIA_OPTIONAL_FIELD_NAME("networkConfigVersion", networkConfigVersion, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("firmwareUpdate", firmwareUpdate, bool), RUVIA_OPTIONAL_FIELD_NAME("deviceConfig", deviceConfig, bool), RUVIA_OPTIONAL_FIELD_NAME("modemControl", modemControl, bool), RUVIA_OPTIONAL_FIELD(terminal, bool), RUVIA_OPTIONAL_FIELD(logs, bool), RUVIA_OPTIONAL_FIELD(vpn, VpnCapabilityDto), RUVIA_OPTIONAL_FIELD(externalIo, ExternalIoCapabilityDto), RUVIA_OPTIONAL_FIELD(managedNetwork, service::message::edge::managed_network::Capability));

RUVIA_MODEL(SerialDebugOpenRequest, RUVIA_REQUIRED_FIELD(path, ruvia::string, RUVIA_MAX_BYTES(96, "串口路径过长")));

RUVIA_MODEL(SerialDebugCommandRequest, RUVIA_REQUIRED_FIELD(action, ruvia::string, RUVIA_ONE_OF("串口操作无效", "manual", "monitor", "write", "keepalive")), RUVIA_REQUIRED_FIELD(requestId, std::int64_t, RUVIA_MIN(2, "指令序号无效"), RUVIA_MAX(9007199254740991LL, "指令序号无效")), RUVIA_OPTIONAL_FIELD(baudRate, std::int64_t), RUVIA_OPTIONAL_FIELD(dataBits, std::int64_t), RUVIA_OPTIONAL_FIELD(stopBits, std::int64_t), RUVIA_OPTIONAL_FIELD(parity, ruvia::string), RUVIA_OPTIONAL_FIELD(rs485, bool), RUVIA_OPTIONAL_FIELD(hex, ruvia::string, RUVIA_MAX_BYTES(2048, "每次最多发送 1024 字节")));

RUVIA_MODEL(NodeSerialOpenInput, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_UUID("节点编号必须是 UUID")), RUVIA_REQUIRED_FIELD(path, ruvia::string, RUVIA_MAX_BYTES(96, "串口路径过长")));

RUVIA_MODEL(TerminalOpenInput, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_UUID("节点编号必须是 UUID")), RUVIA_REQUIRED_FIELD(columns, std::int64_t, RUVIA_MIN(1, "终端参数无效"), RUVIA_MAX(1000LL, "终端参数过大")), RUVIA_REQUIRED_FIELD(rows, std::int64_t, RUVIA_MIN(1, "终端参数无效"), RUVIA_MAX(1000LL, "终端参数过大")));
RUVIA_MODEL(TerminalSessionInput, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_UUID("节点编号必须是 UUID")), RUVIA_REQUIRED_FIELD(sessionId, ruvia::string, RUVIA_UUID("会话编号必须是 UUID")));
RUVIA_MODEL(TerminalResizeInput, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_UUID("节点编号必须是 UUID")), RUVIA_REQUIRED_FIELD(sessionId, ruvia::string, RUVIA_UUID("会话编号必须是 UUID")), RUVIA_REQUIRED_FIELD(columns, std::int64_t, RUVIA_MIN(1, "终端参数无效"), RUVIA_MAX(1000LL, "终端参数过大")), RUVIA_REQUIRED_FIELD(rows, std::int64_t, RUVIA_MIN(1, "终端参数无效"), RUVIA_MAX(1000LL, "终端参数过大")));
RUVIA_MODEL(TerminalWriteInput, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_UUID("节点编号必须是 UUID")), RUVIA_REQUIRED_FIELD(sessionId, ruvia::string, RUVIA_UUID("会话编号必须是 UUID")), RUVIA_REQUIRED_FIELD(content, ruvia::string, RUVIA_MIN_BYTES(4, "终端内容为空"), RUVIA_MAX_BYTES(21848, "终端输入过大")));
RUVIA_MODEL(TerminalAckInput, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_UUID("节点编号必须是 UUID")), RUVIA_REQUIRED_FIELD(sessionId, ruvia::string, RUVIA_UUID("会话编号必须是 UUID")), RUVIA_REQUIRED_FIELD(sequence, std::int64_t, RUVIA_MIN(1, "终端参数无效"), RUVIA_MAX(9007199254740991LL, "终端参数过大")));

RUVIA_MODEL(NodeSerialSessionInput, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_UUID("节点编号必须是 UUID")), RUVIA_REQUIRED_FIELD(sessionId, ruvia::string, RUVIA_UUID("会话编号必须是 UUID")));

RUVIA_MODEL(NodeSerialCommandInput, RUVIA_REQUIRED_FIELD(id, ruvia::string, RUVIA_UUID("节点编号必须是 UUID")), RUVIA_REQUIRED_FIELD(sessionId, ruvia::string, RUVIA_UUID("会话编号必须是 UUID")), RUVIA_REQUIRED_FIELD(command, SerialDebugCommandRequest));

RUVIA_MODEL(SignalDto, RUVIA_OPTIONAL_FIELD(csq, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("rssiDbm", rssiDbm, std::int64_t), RUVIA_OPTIONAL_FIELD(percent, std::int64_t));

RUVIA_MODEL(MobileDto, RUVIA_OPTIONAL_FIELD(available, bool), RUVIA_OPTIONAL_FIELD_NAME("simState", simState, ruvia::string), RUVIA_OPTIONAL_FIELD(iccid, ruvia::string), RUVIA_OPTIONAL_FIELD(signal, SignalDto), RUVIA_OPTIONAL_FIELD(registered, bool), RUVIA_OPTIONAL_FIELD_NAME("registrationStatus", registrationStatus, std::int64_t), RUVIA_OPTIONAL_FIELD(apn, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("operator", operatorName, ruvia::string), RUVIA_OPTIONAL_FIELD(connected, bool), RUVIA_OPTIONAL_FIELD(ipv4, ruvia::string));

RUVIA_MODEL(FirmwareStatusDto, RUVIA_OPTIONAL_FIELD(state, ruvia::string), RUVIA_OPTIONAL_FIELD(message, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("progressPercent", progressPercent, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("downloadedBytes", downloadedBytes, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("totalBytes", totalBytes, std::int64_t));

RUVIA_MODEL(TaskDto, RUVIA_OPTIONAL_FIELD(uncertain, bool), RUVIA_OPTIONAL_FIELD(id, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("taskType", taskType, ruvia::string), RUVIA_OPTIONAL_FIELD(status, ruvia::string), RUVIA_OPTIONAL_FIELD(message, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("progressPercent", progressPercent, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("downloadedBytes", downloadedBytes, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("totalBytes", totalBytes, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("createdAt", createdAt, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("updatedAt", updatedAt, ruvia::string));

RUVIA_MODEL(IoBindingDto, RUVIA_REQUIRED_FIELD(deviceId, ruvia::string), RUVIA_REQUIRED_FIELD(deviceName, ruvia::string), RUVIA_REQUIRED_FIELD(pointId, ruvia::string));
RUVIA_MODEL(IoChannelDto, RUVIA_REQUIRED_FIELD(state, service::message::edge::IoChannelState), RUVIA_REQUIRED_FIELD(bindings, ruvia::array<IoBindingDto>), RUVIA_OPTIONAL_FIELD(pending, TaskDto), RUVIA_OPTIONAL_FIELD(lastControl, TaskDto));
RUVIA_MODEL(IoStateDto, RUVIA_REQUIRED_FIELD(online, bool), RUVIA_REQUIRED_FIELD(current, bool), RUVIA_REQUIRED_FIELD(controlSupported, bool), RUVIA_OPTIONAL_FIELD(observedAtMs, std::int64_t), RUVIA_REQUIRED_FIELD(channels, ruvia::array<IoChannelDto>));
RUVIA_MODEL(IoControlBody, RUVIA_REQUIRED_FIELD(channel, ruvia::string, RUVIA_MIN_BYTES(3, "请选择输出通道"), RUVIA_MAX_BYTES(16, "IO 通道无效")), RUVIA_REQUIRED_FIELD(value, bool), RUVIA_REQUIRED_FIELD(idempotencyKey, ruvia::string, RUVIA_UUID("控制操作标识必须是 UUID")));

RUVIA_MODEL(EdgeNodeDto, RUVIA_OPTIONAL_FIELD(sortOrder, std::int64_t, decltype(kDefaultSortOrder)), RUVIA_OPTIONAL_FIELD(id, ruvia::string), RUVIA_OPTIONAL_FIELD(imei, ruvia::string), RUVIA_OPTIONAL_FIELD(name, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("groupId", groupId, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("groupName", groupName, ruvia::string), RUVIA_OPTIONAL_FIELD(model, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("softwareVersion", softwareVersion, ruvia::string), RUVIA_OPTIONAL_FIELD(hostname, ruvia::string), RUVIA_OPTIONAL_FIELD(architecture, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("openwrtRelease", openwrtRelease, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("enrollmentStatus", enrollmentStatus, ruvia::string), RUVIA_OPTIONAL_FIELD(status, NodeStatusDto), RUVIA_OPTIONAL_FIELD(capability, CapabilityDto), RUVIA_OPTIONAL_FIELD(mobile, MobileDto), RUVIA_OPTIONAL_FIELD(firmware, FirmwareStatusDto), RUVIA_OPTIONAL_FIELD_NAME("vpnVirtualCidrs", vpnVirtualCidrs, ruvia::boxed_array<ruvia::string>), RUVIA_OPTIONAL_FIELD_NAME("createdAt", createdAt, ruvia::string), RUVIA_OPTIONAL_FIELD(interfaces, ruvia::boxed_array<InterfaceDto>), RUVIA_OPTIONAL_FIELD(networks, ruvia::boxed_array<NetworkDto>), RUVIA_OPTIONAL_FIELD_NAME("serialPorts", serialPorts, ruvia::boxed_array<SerialDto>), RUVIA_OPTIONAL_FIELD(tasks, ruvia::boxed_array<TaskDto>));

RUVIA_MODEL(EdgeGroupDto, RUVIA_OPTIONAL_FIELD(id, ruvia::string), RUVIA_OPTIONAL_FIELD(name, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("parentId", parentId, ruvia::string), RUVIA_OPTIONAL_FIELD(status, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("sortOrder", sortOrder, std::int64_t), RUVIA_OPTIONAL_FIELD(remark, ruvia::string), RUVIA_OPTIONAL_FIELD_NAME("nodeCount", nodeCount, std::int64_t));

RUVIA_MODEL(EdgePageDto, RUVIA_OPTIONAL_FIELD(list, ruvia::boxed_array<EdgeNodeDto>), RUVIA_OPTIONAL_FIELD(total, std::int64_t), RUVIA_OPTIONAL_FIELD(page, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("totalPages", totalPages, std::int64_t));

RUVIA_MODEL(LogLineDto, RUVIA_OPTIONAL_FIELD(time, ruvia::string), RUVIA_OPTIONAL_FIELD(level, ruvia::string), RUVIA_OPTIONAL_FIELD(source, ruvia::string), RUVIA_OPTIONAL_FIELD(message, ruvia::string), RUVIA_OPTIONAL_FIELD(detail, ruvia::string));

RUVIA_MODEL(LogsDto, RUVIA_OPTIONAL_FIELD(lines, ruvia::boxed_array<LogLineDto>));

RUVIA_MODEL(EdgeGroupsResponse, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, ruvia::boxed_array<EdgeGroupDto>));

RUVIA_MODEL(EdgeNodeResponse, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, EdgeNodeDto));

RUVIA_MODEL(IoStateResponse, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, IoStateDto));
RUVIA_MODEL(IoControlResponse, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, TaskDto));
RUVIA_MODEL(ModbusGatewayResponse, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, ModbusGatewayBody));
RUVIA_MODEL(ModbusGatewayPointsResponse, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, ModbusGatewayPointsDto));

RUVIA_MODEL(EdgePageResponse, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::string), RUVIA_REQUIRED_FIELD(data, EdgePageDto));

} // namespace service::edge_node

// Edge debug WebSocket protocol: request envelope, per-connection state and
// typed event dispatch. No I/O; the session loop lives in the service.
namespace service::edge_node::debug {

class EventError final : public std::runtime_error {
  public:
    EventError(std::int64_t code, std::string message)
        : std::runtime_error(std::move(message)), code(code) {}

    const std::int64_t code;
};

struct Request final {
    std::string id;
    std::string event;
    std::string data;

    static Request parse(std::string_view wire) {
        if (wire.size() > 64U * 1024U) {
            throw EventError(10002, "消息过大");
        }
        const auto value = std::move(ruvia::json_value::parse(wire)).take_value();
        if (!value.is_object()) {
            throw EventError(10002, "消息格式无效");
        }
        unsigned fields = 0;
        const auto validFields = value.for_each_field([&](std::string_view key, const ruvia::json_value&) {
            const unsigned bit = key == "id" ? 1U : key == "event" ? 2U
                : key == "data"                                    ? 4U
                                                                   : 0U;
            if (!bit || (fields & bit)) {
                return false;
            }
            fields |= bit;
            return true;
        });
        const auto id = value.get<ruvia::string>("id").take_value();
        const auto event = value.get<ruvia::string>("event").take_value();
        const auto data = value.get<ruvia::json_value>("data").take_value();
        if (!id || !ruvia::uuid::try_parse(id->view()) || !event || event->empty() ||
            event->view().size() > 128 || !data || !validFields || fields != 7U) {
            throw EventError(10002, "事件编号、名称或参数无效");
        }
        for (const auto c : event->view()) {
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_')) {
                throw EventError(10002, "事件名称无效");
            }
        }
        return { std::string(id->view()), std::string(event->view()), std::string(data->view()) };
    }
};

struct SessionIdentity final {
    const std::string connectionId;
    std::string accessToken;
    std::uint64_t revision{};
};

class EventContext;

// Resource implementations retain only state belonging to this connection.
// Their close operation uses the accepting Worker's business context.
class ConnectionResource {
  public:
    ConnectionResource(std::string owner, std::string permission)
        : owner(std::move(owner)), permission(std::move(permission)) {}

    virtual ~ConnectionResource() = default;
    virtual ruvia::task<void> close(EventContext& context) = 0;
    const std::string owner;
    const std::string permission;
    ruvia::stop_source lifetime;
};

using ConnectionResources = std::unordered_map<std::string, std::shared_ptr<ConnectionResource>>;

struct EventResult final {
    std::string data{ "null" };
    // Directed live topic that re-invokes a subscription (empty: one reply).
    std::string topic;
    bool identityChanged{};
    ruvia::stop_token lifetime;
    bool more{};
    bool incremental{};
};

struct EventPolicy final {
    bool authenticated{ true };
    std::string_view permission;
};

// One accepted request of a connection until it completes or is cancelled.
struct Operation final {
    explicit Operation(const ruvia::worker_ref& worker)
        : completion(ruvia::make_channel<int>(worker, { .capacity_ = 1 })) {}

    Request request;
    ruvia::stop_source stop;
    std::any state;
    std::pair<ruvia::channel_sender<int>, ruvia::channel_receiver<int>> completion;
};

// Typed event table of one connection. `Context` is the per-invocation event
// context (service::edge_node::debug::EventContext in production); `Invoker` is the
// service adapter that decodes the body and runs the handler.
template <typename Context>
class EventRegistry final {
  public:
    using Invoker = ruvia::task<EventResult> (*)(void*, Context&);

    void add(std::string_view name, void* handlers, Invoker invoke, EventPolicy policy = {}) {
        if (sealed_) {
            throw std::logic_error("event registration is sealed");
        }
        if (name.empty()) {
            throw std::invalid_argument("empty event name");
        }
        if (!policy.authenticated && !policy.permission.empty()) {
            throw std::logic_error("anonymous event cannot require a permission");
        }
        const auto [entry, inserted] = handlers_.emplace(std::string(name), Entry{ handlers, invoke, policy });
        if (!inserted) {
            throw std::logic_error("duplicate event: " + std::string(name));
        }
    }

    void seal() noexcept { sealed_ = true; }

    EventPolicy policy(std::string_view name) const {
        const auto found = handlers_.find(std::string(name));
        if (found == handlers_.end()) {
            throw EventError(10003, "事件不存在");
        }
        return found->second.policy;
    }

    [[nodiscard]] ruvia::task<EventResult> invoke(Context& context) const {
        if (!sealed_) {
            throw std::logic_error("event registration is not sealed");
        }
        const auto found = handlers_.find(context.request.event);
        if (found == handlers_.end()) {
            throw EventError(10003, "事件不存在");
        }
        return found->second.invoke(found->second.handlers, context);
    }

  private:
    struct Entry {
        void* handlers;
        Invoker invoke;
        EventPolicy policy;
    };

    std::unordered_map<std::string, Entry> handlers_;
    bool sealed_{};
};

} // namespace service::edge_node::debug
