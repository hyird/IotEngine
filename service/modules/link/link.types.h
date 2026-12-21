#pragma once

#include <cstdint>

#include <ruvia/model_schema.h>

namespace service::link {

inline constexpr auto kDefaultKeepAliveSeconds = RUVIA_DEFAULT(60){};
inline constexpr auto kDefaultPage = RUVIA_DEFAULT(1){};
inline constexpr auto kDefaultPageSize = RUVIA_DEFAULT(10){};

RUVIA_MODEL(LinkDebugPacketDto, RUVIA_REQUIRED_FIELD_NAME("acquisition_id", acquisitionId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(direction, ruvia::model_string), RUVIA_OPTIONAL_FIELD(source, ruvia::model_string), RUVIA_OPTIONAL_FIELD(address, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_node_id", edgeNodeId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_node_name", edgeNodeName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("payload_hex", payloadHex, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("time_ms", timeMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("transport_status", transportStatus, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("response_status", responseStatus, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("parse_status", parseStatus, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("revision", revision, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("reply_to_packet_id", replyToPacketId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("parsed_json", parsedJson, ruvia::model_string));
RUVIA_MODEL(LinkDebugAcquisitionDto, RUVIA_REQUIRED_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("started_at_ms", startedAtMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("finished_at_ms", finishedAtMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("last_packet_at_ms", lastPacketAtMs, ruvia::model_string), RUVIA_OPTIONAL_FIELD(state, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("device_id", deviceId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(packets, ruvia::model_boxed_array<LinkDebugPacketDto>));

RUVIA_MODEL(LinkDebugBody, RUVIA_REQUIRED_FIELD(enabled, bool));

RUVIA_MODEL(MqttConnectionBody, RUVIA_REQUIRED_FIELD(clientId, ruvia::model_string, RUVIA_MIN_BYTES(1, "MQTT Client ID 不能为空"), RUVIA_MAX_BYTES(128, "MQTT Client ID 过长")), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string, RUVIA_MAX_BYTES(1024, "MQTT 用户名过长")), RUVIA_OPTIONAL_FIELD(password, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(1024, "MQTT 密码过长")), RUVIA_OPTIONAL_FIELD(keepAliveSeconds, std::int64_t, decltype(kDefaultKeepAliveSeconds), RUVIA_MIN(1, "MQTT 保活时间必须大于 0"), RUVIA_MAX(65535, "MQTT 保活时间过长")));

RUVIA_MODEL(MqttConnectionDto, RUVIA_REQUIRED_FIELD(clientId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("hasPassword", hasPassword, bool), RUVIA_OPTIONAL_FIELD(keepAliveSeconds, std::int64_t));

RUVIA_MODEL(LinkTargetBody, RUVIA_OPTIONAL_FIELD(mqtt, MqttConnectionBody), RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_MAX_BYTES(64, "目标 ID 不能超过 64 个字符")), RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_MAX_BYTES(100, "目标名称不能超过 100 个字符")), RUVIA_REQUIRED_FIELD(ip, ruvia::model_string, RUVIA_MAX_BYTES(253, "目标地址不能超过 253 个字符")), RUVIA_REQUIRED_FIELD(port, std::int64_t, RUVIA_MIN(1, "目标端口必须在 1 - 65535 之间"), RUVIA_MAX(65535, "目标端口必须在 1 - 65535 之间")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("目标状态无效", "enabled", "disabled")));

RUVIA_MODEL(LinkEndpointBody, RUVIA_OPTIONAL_FIELD(transport, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("interface", interfaceName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("baud_rate", baudRate, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("data_bits", dataBits, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("stop_bits", stopBits, std::int64_t), RUVIA_OPTIONAL_FIELD(parity, ruvia::model_string), RUVIA_OPTIONAL_FIELD(rs485, bool),

            RUVIA_OPTIONAL_FIELD(mode, ruvia::model_string),
            RUVIA_OPTIONAL_FIELD(ip, ruvia::model_string),
            RUVIA_OPTIONAL_FIELD(port, std::int64_t),
            RUVIA_OPTIONAL_FIELD(targets, ruvia::model_array<LinkTargetBody>));

RUVIA_MODEL(SaveLinkBody, RUVIA_OPTIONAL_FIELD(execution, ruvia::model_string, RUVIA_ONE_OF("采集位置无效", "collector", "edge")), RUVIA_OPTIONAL_FIELD_NAME("edge_node_id", edgeNodeId, ruvia::model_string), RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(1, "链路名称不能为空"), RUVIA_MAX_BYTES(100, "链路名称不能超过 100 个字符")), RUVIA_REQUIRED_FIELD(protocol, ruvia::model_string, RUVIA_ONE_OF("协议无效", "SL651", "Modbus", "S7", "MC", "FINS", "DLT645", "MQTT", "ExternalIO")), RUVIA_REQUIRED_FIELD(endpoint, LinkEndpointBody), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")));

RUVIA_MODEL(LinkEventsQuery, RUVIA_OPTIONAL_FIELD_NAME("debugLinkId", debugLinkId, ruvia::model_string, RUVIA_UUID("调试链路 ID 必须是 UUID")));
RUVIA_MODEL(LinkSessionParams, RUVIA_REQUIRED_FIELD(sessionId, ruvia::model_string, RUVIA_UUID("sessionId 必须是 UUID")));
RUVIA_MODEL(LinkEventsScopeBody, RUVIA_OPTIONAL_FIELD(page, std::int64_t, RUVIA_NULLABLE, RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t, RUVIA_NULLABLE, RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(keyword, ruvia::model_string, RUVIA_NULLABLE), RUVIA_OPTIONAL_FIELD(mode, ruvia::model_string, RUVIA_NULLABLE, RUVIA_ONE_OF("链路模式无效", "TCP Server", "TCP Client")), RUVIA_OPTIONAL_FIELD(protocol, ruvia::model_string, RUVIA_NULLABLE, RUVIA_ONE_OF("协议无效", "SL651", "Modbus", "S7", "MC", "FINS", "DLT645", "MQTT")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_NULLABLE, RUVIA_ONE_OF("状态无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD_NAME("debugLinkId", debugLinkId, ruvia::model_string, RUVIA_NULLABLE, RUVIA_UUID("调试链路 ID 必须是 UUID")));

RUVIA_MODEL(LinkListQuery, RUVIA_OPTIONAL_FIELD(page, std::int64_t, decltype(kDefaultPage), RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t, decltype(kDefaultPageSize), RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(keyword, ruvia::model_string), RUVIA_OPTIONAL_FIELD(mode, ruvia::model_string, RUVIA_ONE_OF("链路模式无效", "TCP Server", "TCP Client")), RUVIA_OPTIONAL_FIELD(protocol, ruvia::model_string, RUVIA_ONE_OF("协议无效", "SL651", "Modbus", "S7", "MC", "FINS", "DLT645", "MQTT")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")));

RUVIA_MODEL(LinkIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("id 必须是 UUID")));

RUVIA_MODEL(RuntimeDto, RUVIA_OPTIONAL_FIELD(state, ruvia::model_string), RUVIA_OPTIONAL_FIELD(reason, ruvia::model_string), RUVIA_OPTIONAL_FIELD(error, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("clientCount", clientCount, std::int64_t), RUVIA_OPTIONAL_FIELD(clients, ruvia::model_boxed_array<ruvia::model_string>), RUVIA_OPTIONAL_FIELD_NAME("lastActivityAt", lastActivityAt, ruvia::model_string));

RUVIA_MODEL(LinkTargetDto, RUVIA_OPTIONAL_FIELD(mqtt, MqttConnectionDto), RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(ip, ruvia::model_string), RUVIA_OPTIONAL_FIELD(port, std::int64_t), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(runtime, RuntimeDto));

RUVIA_MODEL(LinkEndpointDto, RUVIA_OPTIONAL_FIELD(transport, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("interface", interfaceName, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("baud_rate", baudRate, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("data_bits", dataBits, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("stop_bits", stopBits, std::int64_t), RUVIA_OPTIONAL_FIELD(parity, ruvia::model_string), RUVIA_OPTIONAL_FIELD(rs485, bool),

            RUVIA_OPTIONAL_FIELD(mode, ruvia::model_string),
            RUVIA_OPTIONAL_FIELD(ip, ruvia::model_string),
            RUVIA_OPTIONAL_FIELD(port, std::int64_t),
            RUVIA_OPTIONAL_FIELD(targets, ruvia::model_boxed_array<LinkTargetDto>));

RUVIA_MODEL(LinkItemDto, RUVIA_OPTIONAL_FIELD_NAME("debug_enabled", debugEnabled, bool), RUVIA_OPTIONAL_FIELD(execution, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("edge_node_id", edgeNodeId, ruvia::model_string), RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(protocol, ruvia::model_string), RUVIA_OPTIONAL_FIELD(endpoint, LinkEndpointDto), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(runtime, RuntimeDto), RUVIA_OPTIONAL_FIELD_NAME("created_by", createdBy, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("created_at", createdAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("updated_at", updatedAt, ruvia::model_string));

RUVIA_MODEL(LinkEnumsDto, RUVIA_OPTIONAL_FIELD(modes, ruvia::model_boxed_array<ruvia::model_string>), RUVIA_OPTIONAL_FIELD(protocols, ruvia::model_boxed_array<ruvia::model_string>), RUVIA_OPTIONAL_FIELD(statuses, ruvia::model_boxed_array<ruvia::model_string>));

RUVIA_MODEL(LinkPageDataDto, RUVIA_OPTIONAL_FIELD(list, ruvia::model_boxed_array<LinkItemDto>), RUVIA_OPTIONAL_FIELD(total, std::int64_t), RUVIA_OPTIONAL_FIELD(page, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("totalPages", totalPages, std::int64_t));

RUVIA_MODEL(PublicIpDto, RUVIA_OPTIONAL_FIELD(ip, ruvia::model_string));

RUVIA_MODEL(LinkDebugPacketsResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, ruvia::model_boxed_array<LinkDebugAcquisitionDto>));
RUVIA_MODEL(LinkPageResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, LinkPageDataDto));
RUVIA_MODEL(LinkEnumsResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, LinkEnumsDto));
RUVIA_MODEL(PublicIpResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, PublicIpDto));
} // namespace service::link
