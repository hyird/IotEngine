#pragma once
#include <cctype>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/json_value.h>
#include <ruvia/model_schema.h>

#include "service/common/device_parameter.h"
#include "service/common/http.h"
#include "service/common/mqtt_report.h"
#include "service/common/uuid.h"
#include "service/modules/link/link.types.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::device {

// 不分页历史查询（按时间范围取全部记录）的记录数上限，超过时拒绝并要求缩小时间范围。
inline constexpr std::int64_t kHistoryRangeRecordLimit{ 50000 };

RUVIA_MODEL(DeviceCardPoint, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(field, ruvia::model_string), RUVIA_OPTIONAL_FIELD(visible, bool), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string));
RUVIA_MODEL(DeviceMqttCardConfiguration, RUVIA_REQUIRED_FIELD(points, ruvia::model_array<DeviceCardPoint>), RUVIA_OPTIONAL_FIELD(reports, ruvia::model_array<service::common::MqttReport>), RUVIA_OPTIONAL_FIELD(derivedPoints, ruvia::model_array<DeviceCardPoint>), RUVIA_OPTIONAL_FIELD(pointVisibility, ruvia::json_object), RUVIA_OPTIONAL_FIELD(commandTopic, ruvia::model_string), RUVIA_OPTIONAL_FIELD(commandTemplate, ruvia::model_string));

RUVIA_MODEL(DeviceDebugPacketDto, RUVIA_REQUIRED_FIELD_NAME("acquisition_id", acquisitionId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(direction, ruvia::model_string), RUVIA_OPTIONAL_FIELD(source, ruvia::model_string), RUVIA_OPTIONAL_FIELD(address, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_node_id", edgeNodeId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_node_name", edgeNodeName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("payload_hex", payloadHex, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("time_ms", timeMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("transport_status", transportStatus, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("response_status", responseStatus, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("parse_status", parseStatus, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("revision", revision, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("reply_to_packet_id", replyToPacketId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("parsed_json", parsedJson, ruvia::model_string));
RUVIA_MODEL(DeviceDebugAcquisitionDto, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("started_at_ms", startedAtMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("finished_at_ms", finishedAtMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("last_packet_at_ms", lastPacketAtMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD(state, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(packets, ruvia::model_boxed_array<DeviceDebugPacketDto>));

RUVIA_MODEL(DeviceEventsQuery, RUVIA_OPTIONAL_FIELD_NAME("debugDeviceId", debugDeviceId, ruvia::model_string, RUVIA_UUID("调试设备 ID 必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("commandIds", commandIds, ruvia::model_string, RUVIA_MIN_BYTES(1, "至少指定一条指令"), RUVIA_MAX_BYTES(9471, "最多指定 256 条指令")));
RUVIA_MODEL(DeviceSessionParams, RUVIA_REQUIRED_FIELD(sessionId, ruvia::model_string, RUVIA_UUID("sessionId 必须是 UUID")));
RUVIA_MODEL(DeviceEventsScopeBody, RUVIA_OPTIONAL_FIELD_NAME("debugDeviceId", debugDeviceId, ruvia::model_string, RUVIA_NULLABLE, RUVIA_UUID("调试设备 ID 必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("commandIds", commandIds, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MIN_BYTES(1, "至少指定一条指令"), RUVIA_MAX_BYTES(9471, "最多指定 256 条指令")));
RUVIA_MODEL(DeviceDebugBody, RUVIA_REQUIRED_FIELD(enabled, bool));

enum class DeviceAccessLevel : std::int64_t {
    none = 0,
    view = 1,
    operate = 2,
    owner = 4,
};

struct DeviceActor final {
    std::string userId;
    std::string departmentId;
    std::string departmentPath;
    bool superadmin{};
    bool canEdit{};
    bool canDelete{};
    bool canShare{};
    bool canCommand{};
    bool canGroupShare{};
};

struct DeviceAccessDecision final {
    DeviceActor actor;
    DeviceAccessLevel level{ DeviceAccessLevel::none };
};

struct DeviceAccessCapabilities final {
    bool canEdit{};
    bool canDelete{};
    bool canShare{};
    bool canCommand{};
    std::string_view accessLevel{ "none" };
};

// 设备时区格式校验：[+-]HH:MM，范围 -14:00 .. +14:00（空视为合法，可选字段）。
inline bool isDeviceTimezone(const ruvia::model_string& value) {
    const std::string_view v = value.view();
    if (v.empty()) {
        return true;
    }
    if (v.size() != 6 || (v[0] != '+' && v[0] != '-') || v[3] != ':') {
        return false;
    }
    for (const std::size_t i : { std::size_t{ 1 }, std::size_t{ 2 }, std::size_t{ 4 }, std::size_t{ 5 } }) {
        if (!std::isdigit(static_cast<unsigned char>(v[i]))) {
            return false;
        }
    }
    const int hh = (v[1] - '0') * 10 + (v[2] - '0');
    const int mm = (v[4] - '0') * 10 + (v[5] - '0');
    if (hh == 14) {
        return mm == 0;
    }
    return hh <= 13 && mm <= 59;
}

RUVIA_MODEL(DeviceIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("id 必须是 UUID")));

// ===== 设备分享 =====

RUVIA_MODEL(DeviceShareBodyItem, RUVIA_OPTIONAL_FIELD_NAME("subject_type", subjectType, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("subject_id", subjectId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("access_level", accessLevel, ruvia::model_string));

RUVIA_MODEL(ReplaceDeviceSharesBody, RUVIA_REQUIRED_FIELD(shares, ruvia::model_array<DeviceShareBodyItem>, RUVIA_MAX(500, "单次最多设置 500 个分享对象")));

RUVIA_MODEL(DeviceShareItemDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("subject_type", subjectType, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("subject_id", subjectId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("subject_name", subjectName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("access_level", accessLevel, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("source_type", sourceType, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("source_group_id", sourceGroupId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("source_group_name", sourceGroupName, ruvia::model_string), RUVIA_OPTIONAL_FIELD(inherited, bool), RUVIA_OPTIONAL_FIELD_NAME("created_at", createdAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("updated_at", updatedAt, ruvia::model_string));

RUVIA_MODEL(DeviceShareTargetDto, RUVIA_OPTIONAL_FIELD_NAME("subject_type", subjectType, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("subject_id", subjectId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("subject_name", subjectName, ruvia::model_string));

// ===== 设备写侧 Body =====

RUVIA_MODEL(DevicePacketBody, RUVIA_OPTIONAL_FIELD(mode, ruvia::model_string), RUVIA_OPTIONAL_FIELD(content, ruvia::model_string));

// 心跳/注册包内容校验
inline void validatePacket(const std::optional<DevicePacketBody>& packet) {
    if (!packet) {
        return;
    }
    const std::string_view mode =
        packet->template get<"mode">() ? packet->template get<"mode">()->view() : std::string_view("OFF");
    if (mode != "OFF" && mode != "HEX" && mode != "ASCII") {
        service::common::fail(18002, "固有属性无效", 400);
    }
    if (mode == "OFF") {
        return;
    }
    const std::string_view content =
        packet->template get<"content">() ? packet->template get<"content">()->view() : std::string_view{};
    if (content.empty()) {
        service::common::fail(18002, "固有属性无效", 400);
    }
    if (mode == "ASCII" && content.size() > 256) {
        service::common::fail(18002, "注册包或心跳包不能超过 256 字节", 400);
    }
    if (mode == "HEX") {
        std::string stripped;
        for (const char ch : content) {
            if (!std::isspace(static_cast<unsigned char>(ch))) {
                stripped.push_back(ch);
            }
        }
        if (stripped.empty() || stripped.size() % 2 != 0) {
            service::common::fail(18002, "固有属性无效", 400);
        }
        if (stripped.size() / 2 > 256) {
            service::common::fail(18002, "注册包或心跳包不能超过 256 字节", 400);
        }
        for (const char ch : stripped) {
            if (!std::isxdigit(static_cast<unsigned char>(ch))) {
                service::common::fail(18002, "固有属性无效", 400);
            }
        }
    }
}

RUVIA_MODEL(DeviceExternalIoBody, RUVIA_REQUIRED_FIELD(protocolConfigId, ruvia::model_string, RUVIA_UUID("IO 协议配置必须是 UUID")), RUVIA_OPTIONAL_FIELD(derivedPoints, ruvia::model_array<service::protocol::DerivedPointDefinition>, RUVIA_MAX(32, "派生点最多 32 个")));

RUVIA_MODEL(CreateDeviceBody, RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(1, "设备名称长度必须在 1 - 100 之间"), RUVIA_MAX_BYTES(100, "设备名称长度必须在 1 - 100 之间")), RUVIA_REQUIRED_FIELD_NAME("device_code", deviceCode, ruvia::model_string, RUVIA_MIN_BYTES(1, "设备编码长度必须在 1 - 100 之间"), RUVIA_MAX_BYTES(100, "设备编码长度必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD_NAME("link_id", linkId, ruvia::model_string, RUVIA_CUSTOM(service::common::isOptionalUuidField, "链路必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("target_id", targetId, ruvia::model_string), RUVIA_REQUIRED_FIELD_NAME("protocol_config_id", protocolConfigId, ruvia::model_string, RUVIA_UUID("链路和设备类型必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("group_id", groupId, ruvia::model_string, RUVIA_CUSTOM(service::common::isOptionalUuidField, "设备分组必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("sort_order", sortOrder, std::int64_t, RUVIA_MIN(0, "排序序号无效"), RUVIA_MAX(1000000, "排序序号无效")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("固有属性无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD_NAME("online_timeout", onlineTimeout, std::int64_t, RUVIA_MIN(1, "固有属性无效"), RUVIA_MAX(86400, "固有属性无效")), RUVIA_OPTIONAL_FIELD_NAME("remote_control", remoteControl, bool), RUVIA_OPTIONAL_FIELD_NAME("modbus_mode", modbusMode, ruvia::model_string, RUVIA_ONE_OF("固有属性无效", "TCP", "RTU")), RUVIA_OPTIONAL_FIELD_NAME("slave_id", slaveId, std::int64_t, RUVIA_MIN(1, "固有属性无效"), RUVIA_MAX(247, "固有属性无效")), RUVIA_OPTIONAL_FIELD(timezone, ruvia::model_string, RUVIA_CUSTOM(isDeviceTimezone, "固有属性无效")), RUVIA_OPTIONAL_FIELD(heartbeat, DevicePacketBody), RUVIA_OPTIONAL_FIELD(registration, DevicePacketBody), RUVIA_OPTIONAL_FIELD(parameters, ruvia::json_object), RUVIA_OPTIONAL_FIELD(remark, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_connection", edgeConnection, service::link::SaveLinkBody), RUVIA_OPTIONAL_FIELD(externalIo, DeviceExternalIoBody, RUVIA_NULLABLE));

RUVIA_MODEL(UpdateDeviceBody, RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(1, "设备名称长度必须在 1 - 100 之间"), RUVIA_MAX_BYTES(100, "设备名称长度必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD_NAME("device_code", deviceCode, ruvia::model_string, RUVIA_MIN_BYTES(1, "设备编码长度必须在 1 - 100 之间"), RUVIA_MAX_BYTES(100, "设备编码长度必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD_NAME("link_id", linkId, ruvia::model_string, RUVIA_CUSTOM(service::common::isOptionalUuidField, "链路必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("target_id", targetId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("protocol_config_id", protocolConfigId, ruvia::model_string, RUVIA_CUSTOM(service::common::isOptionalUuidField, "链路和设备类型必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("group_id", groupId, ruvia::model_string, RUVIA_CUSTOM(service::common::isOptionalUuidField, "设备分组必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("sort_order", sortOrder, std::int64_t, RUVIA_MIN(0, "排序序号无效"), RUVIA_MAX(1000000, "排序序号无效")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("固有属性无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD_NAME("online_timeout", onlineTimeout, std::int64_t, RUVIA_MIN(1, "固有属性无效"), RUVIA_MAX(86400, "固有属性无效")), RUVIA_OPTIONAL_FIELD_NAME("remote_control", remoteControl, bool), RUVIA_OPTIONAL_FIELD_NAME("modbus_mode", modbusMode, ruvia::model_string, RUVIA_ONE_OF("固有属性无效", "TCP", "RTU")), RUVIA_OPTIONAL_FIELD_NAME("slave_id", slaveId, std::int64_t, RUVIA_MIN(1, "固有属性无效"), RUVIA_MAX(247, "固有属性无效")), RUVIA_OPTIONAL_FIELD(timezone, ruvia::model_string, RUVIA_CUSTOM(isDeviceTimezone, "固有属性无效")), RUVIA_OPTIONAL_FIELD(heartbeat, DevicePacketBody), RUVIA_OPTIONAL_FIELD(registration, DevicePacketBody), RUVIA_OPTIONAL_FIELD(parameters, ruvia::json_object), RUVIA_OPTIONAL_FIELD(remark, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_connection", edgeConnection, service::link::SaveLinkBody), RUVIA_OPTIONAL_FIELD(externalIo, DeviceExternalIoBody, RUVIA_NULLABLE));

RUVIA_MODEL(ReorderDevicesBody, RUVIA_REQUIRED_FIELD_NAME("device_ids", deviceIds, ruvia::model_array<ruvia::model_string>, RUVIA_MIN(1, "请至少选择一台设备"), RUVIA_MAX(1000, "单次最多排序 1000 台设备")), RUVIA_OPTIONAL_FIELD_NAME("group_id", groupId, ruvia::model_string, RUVIA_CUSTOM(service::common::isOptionalUuidField, "设备分组必须是 UUID"), RUVIA_NULLABLE));

// ===== 设备读侧 DTO =====

// 心跳包 / 注册包（透传 DB jsonb 的 mode + 可选 content）
RUVIA_MODEL(DevicePacketDto, RUVIA_OPTIONAL_FIELD(mode, ruvia::model_string), RUVIA_OPTIONAL_FIELD(content, ruvia::model_string));

RUVIA_MODEL(DeviceCommandElementBody, RUVIA_OPTIONAL_FIELD_NAME("elementId", elementId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string));

RUVIA_MODEL(DeviceCommandBody, RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string, RUVIA_UUID("控制消息 ID 必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("idempotency_key", idempotencyKey, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("deviceId", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(elements, ruvia::model_array<DeviceCommandElementBody>, RUVIA_MIN(1, "请至少选择一个下发要素"), RUVIA_MAX(256, "单次最多下发 256 个要素")));

RUVIA_MODEL(DeviceCommandCreateDto, RUVIA_OPTIONAL_FIELD_NAME("command_ids", commandIds, ruvia::model_boxed_array<ruvia::model_string>), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string));

RUVIA_MODEL(DeviceCommandActualValueDto, RUVIA_OPTIONAL_FIELD_NAME("element_id", elementId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(kind, ruvia::model_string), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string));

RUVIA_MODEL(DeviceCommandStatusDto, RUVIA_OPTIONAL_FIELD_NAME("command_id", commandId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_code", deviceCode, ruvia::model_string), RUVIA_OPTIONAL_FIELD(protocol, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("created_at_ms", createdAtMs, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("completed_at_ms", completedAtMs, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("actual_values", actualValues, ruvia::model_boxed_array<DeviceCommandActualValueDto>));

RUVIA_MODEL(DeviceCommandStatusesDto, RUVIA_OPTIONAL_FIELD(complete, bool), RUVIA_OPTIONAL_FIELD(statuses, ruvia::model_boxed_array<DeviceCommandStatusDto>));

RUVIA_MODEL(DeviceElementDto, RUVIA_OPTIONAL_FIELD(visible, bool), RUVIA_OPTIONAL_FIELD(quality, ruvia::model_string), RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string), RUVIA_OPTIONAL_FIELD(dataType, ruvia::model_string), RUVIA_OPTIONAL_FIELD(scale, double), RUVIA_OPTIONAL_FIELD(decimals, std::int64_t), RUVIA_OPTIONAL_FIELD(group, ruvia::model_string), RUVIA_OPTIONAL_FIELD(encode, ruvia::model_string));

RUVIA_MODEL(DeviceCommandOptionDto, RUVIA_OPTIONAL_FIELD(label, ruvia::model_string), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string));

RUVIA_MODEL(DeviceCommandOperationElementDto, RUVIA_OPTIONAL_FIELD(required, bool), RUVIA_OPTIONAL_FIELD_NAME("elementId", elementId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(value, ruvia::model_string), RUVIA_OPTIONAL_FIELD(unit, ruvia::model_string), RUVIA_OPTIONAL_FIELD(options, ruvia::model_boxed_array<DeviceCommandOptionDto>), RUVIA_OPTIONAL_FIELD_NAME("registerType", registerType, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("dataType", dataType, ruvia::model_string), RUVIA_OPTIONAL_FIELD(size, std::int64_t), RUVIA_OPTIONAL_FIELD(encode, ruvia::model_string), RUVIA_OPTIONAL_FIELD(length, std::int64_t), RUVIA_OPTIONAL_FIELD(digits, std::int64_t));

RUVIA_MODEL(DeviceCommandOperationDto, RUVIA_OPTIONAL_FIELD(mqttMessageId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(elements, ruvia::model_boxed_array<DeviceCommandOperationElementDto>));

RUVIA_MODEL(EdgeStatusDto, RUVIA_OPTIONAL_FIELD(state, ruvia::model_string), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("clientCount", clientCount, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("lastActivityAt", lastActivityAt, ruvia::model_string));

RUVIA_MODEL(DeviceItemDto, RUVIA_OPTIONAL_FIELD(identityProperty, ruvia::model_string), RUVIA_OPTIONAL_FIELD(cardPointIds, ruvia::model_array<ruvia::model_string>), RUVIA_OPTIONAL_FIELD_NAME("debug_enabled", debugEnabled, bool), RUVIA_OPTIONAL_FIELD_NAME("link_debug_enabled", linkDebugEnabled, bool), RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_code", deviceCode, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("link_id", linkId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_node_id", edgeNodeId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_node_name", edgeNodeName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_node_imei", edgeNodeImei, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_transport", edgeTransport, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_interface", edgeInterface, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_mode", edgeMode, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_ip", edgeIp, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_port", edgePort, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("serial_baud_rate", serialBaudRate, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("serial_data_bits", serialDataBits, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("serial_stop_bits", serialStopBits, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("serial_parity", serialParity, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("target_id", targetId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("protocol_config_id", protocolConfigId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("group_id", groupId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("sort_order", sortOrder, std::int64_t), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("online_timeout", onlineTimeout, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("remote_control", remoteControl, bool), RUVIA_OPTIONAL_FIELD_NAME("modbus_mode", modbusMode, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("slave_id", slaveId, std::int64_t), RUVIA_OPTIONAL_FIELD(timezone, ruvia::model_string), RUVIA_OPTIONAL_FIELD(heartbeat, DevicePacketDto), RUVIA_OPTIONAL_FIELD(registration, DevicePacketDto), RUVIA_OPTIONAL_FIELD(parameters, ruvia::json_object), RUVIA_OPTIONAL_FIELD(parameterDefinitions, ruvia::model_array<service::common::DeviceParameterDefinition>), RUVIA_OPTIONAL_FIELD(remark, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("created_by", createdBy, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("created_at", createdAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("updated_at", updatedAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("link_name", linkName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("link_mode", linkMode, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("link_protocol", linkProtocol, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("protocol_name", protocolName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("protocol_type", protocolType, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("read_interval", readInterval, double), RUVIA_OPTIONAL_FIELD_NAME("storage_policy", storagePolicy, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("element_count", elementCount, std::int64_t), RUVIA_OPTIONAL_FIELD(connected, bool), RUVIA_OPTIONAL_FIELD_NAME("connectionState", connectionState, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edgeStatus", edgeStatus, EdgeStatusDto), RUVIA_OPTIONAL_FIELD_NAME("reportTime", reportTime, ruvia::model_string), RUVIA_OPTIONAL_FIELD(elements, ruvia::model_boxed_array<DeviceElementDto>), RUVIA_OPTIONAL_FIELD_NAME("commandOperations", commandOperations, ruvia::model_boxed_array<DeviceCommandOperationDto>), RUVIA_OPTIONAL_FIELD_NAME("can_edit", canEdit, bool), RUVIA_OPTIONAL_FIELD_NAME("can_delete", canDelete, bool), RUVIA_OPTIONAL_FIELD_NAME("can_share", canShare, bool), RUVIA_OPTIONAL_FIELD_NAME("can_command", canCommand, bool), RUVIA_OPTIONAL_FIELD_NAME("access_level", accessLevel, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("runtimeState", runtimeState, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("runtimeReason", runtimeReason, ruvia::model_string), RUVIA_OPTIONAL_FIELD(externalIo, DeviceExternalIoBody, RUVIA_NULLABLE));

using DeviceItems = std::map<std::string, DeviceItemDto*, std::less<>>;

RUVIA_MODEL(DeviceOptionDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_code", deviceCode, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("can_edit", canEdit, bool), RUVIA_OPTIONAL_FIELD_NAME("can_delete", canDelete, bool), RUVIA_OPTIONAL_FIELD_NAME("can_share", canShare, bool), RUVIA_OPTIONAL_FIELD_NAME("can_command", canCommand, bool), RUVIA_OPTIONAL_FIELD_NAME("access_level", accessLevel, ruvia::model_string));

RUVIA_MODEL(DeviceRealtimeDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_code", deviceCode, ruvia::model_string), RUVIA_OPTIONAL_FIELD(connected, bool), RUVIA_OPTIONAL_FIELD_NAME("connectionState", connectionState, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("reportTime", reportTime, ruvia::model_string), RUVIA_OPTIONAL_FIELD(elements, ruvia::model_boxed_array<DeviceElementDto>), RUVIA_OPTIONAL_FIELD_NAME("edge_node_id", edgeNodeId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_transport", edgeTransport, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edgeStatus", edgeStatus, EdgeStatusDto), RUVIA_OPTIONAL_FIELD_NAME("can_edit", canEdit, bool), RUVIA_OPTIONAL_FIELD_NAME("can_delete", canDelete, bool), RUVIA_OPTIONAL_FIELD_NAME("can_share", canShare, bool), RUVIA_OPTIONAL_FIELD_NAME("can_command", canCommand, bool), RUVIA_OPTIONAL_FIELD_NAME("access_level", accessLevel, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("runtimeState", runtimeState, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("runtimeReason", runtimeReason, ruvia::model_string));

RUVIA_MODEL(DevicePageDataDto, RUVIA_OPTIONAL_FIELD(list, ruvia::model_boxed_array<DeviceItemDto>), RUVIA_OPTIONAL_FIELD(total, std::int64_t));
RUVIA_MODEL(DeviceRealtimePageDto, RUVIA_OPTIONAL_FIELD(list, ruvia::model_boxed_array<DeviceRealtimeDto>), RUVIA_OPTIONAL_FIELD(total, std::int64_t));

RUVIA_MODEL(DeviceCommandCreateResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, DeviceCommandCreateDto));

// ===== 设备分组（合并入 device 模块，子资源）=====

RUVIA_MODEL(CreateDeviceGroupBody, RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(1, "分组名称长度必须在 1 - 100 之间"), RUVIA_MAX_BYTES(100, "分组名称长度必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD_NAME("parent_id", parentId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("设备分组参数无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD_NAME("sort_order", sortOrder, std::int64_t, RUVIA_MIN(0, "设备分组参数无效")), RUVIA_OPTIONAL_FIELD(remark, ruvia::model_string));

RUVIA_MODEL(UpdateDeviceGroupBody, RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(1, "分组名称长度必须在 1 - 100 之间"), RUVIA_MAX_BYTES(100, "分组名称长度必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD_NAME("parent_id", parentId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("设备分组参数无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD_NAME("sort_order", sortOrder, std::int64_t, RUVIA_MIN(0, "设备分组参数无效")), RUVIA_OPTIONAL_FIELD(remark, ruvia::model_string));

RUVIA_MODEL(DeviceGroupItemDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("parent_id", parentId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("sort_order", sortOrder, std::int64_t), RUVIA_OPTIONAL_FIELD(remark, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("deviceCount", deviceCount, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("created_at", createdAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("updated_at", updatedAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("can_share", canShare, bool));

// page 与 pageSize 同时传入为分页查询，同时省略为按时间范围取全部记录；只传其一由 Service 拒绝。
RUVIA_MODEL(DeviceHistoryQuery, RUVIA_REQUIRED_FIELD(startTime, ruvia::model_string, RUVIA_MIN_BYTES(1, "startTime 不能为空")), RUVIA_REQUIRED_FIELD(endTime, ruvia::model_string, RUVIA_MIN_BYTES(1, "endTime 不能为空")), RUVIA_OPTIONAL_FIELD(page, std::int64_t, RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD(pageSize, std::int64_t, RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")));

RUVIA_MODEL(DeviceDebugPacketsResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, ruvia::model_boxed_array<DeviceDebugAcquisitionDto>));
RUVIA_MODEL(DeviceSharesResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, ruvia::model_boxed_array<DeviceShareItemDto>));
RUVIA_MODEL(DeviceShareTargetsResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, ruvia::model_boxed_array<DeviceShareTargetDto>));
RUVIA_MODEL(DevicePageResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, DevicePageDataDto));
RUVIA_MODEL(DeviceDetailResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, DeviceItemDto));
RUVIA_MODEL(DeviceCommandStatusesResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, DeviceCommandStatusesDto));
RUVIA_MODEL(DeviceOptionsResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, ruvia::model_boxed_array<DeviceOptionDto>));
RUVIA_MODEL(DeviceRealtimeResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, DeviceRealtimePageDto));
RUVIA_MODEL(ModbusDevicesQuery, RUVIA_REQUIRED_FIELD(deviceIds, ruvia::model_string, RUVIA_MIN_BYTES(36, "至少指定一个设备 ID"), RUVIA_MAX_BYTES(4735, "最多订阅 128 个设备")));
RUVIA_MODEL(ModbusCommandEventsQuery, RUVIA_REQUIRED_FIELD(commandIds, ruvia::model_string, RUVIA_MIN_BYTES(36, "至少指定一个命令 ID"), RUVIA_MAX_BYTES(9471, "最多订阅 256 条命令")));
RUVIA_MODEL(ModbusPointOperation, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string));
RUVIA_MODEL(ModbusPoint, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string), RUVIA_REQUIRED_FIELD(unit, ruvia::model_string), RUVIA_REQUIRED_FIELD(dataType, ruvia::model_string), RUVIA_REQUIRED_FIELD(readable, bool), RUVIA_REQUIRED_FIELD(operations, ruvia::model_boxed_array<ModbusPointOperation>));
RUVIA_MODEL(ModbusPointsResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_REQUIRED_FIELD(data, ruvia::model_boxed_array<ModbusPoint>));

RUVIA_MODEL(DeviceGroupListResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, ruvia::model_boxed_array<DeviceGroupItemDto>));

} // namespace service::device
