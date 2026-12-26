#include "service/modules/device/query/query.service.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_entity_codec.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/collector/collector.port.h"
#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/common/telemetry/defaults.h"
#include "service/common/telemetry/latest.message.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/port.h"
#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/external_io/external_io.service.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_access_policy.service.h"
#include "service/modules/device_access/device_scope_query.service.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
#include "service/utils/text.h"

namespace service::device {

namespace {

namespace sql = service::common::database;

constexpr std::string_view kJsonEachValueColumn = "value";

std::int64_t toInt(std::string_view value, std::int64_t fallback = 0) {
    return service::utils::parseInt64(std::optional<std::string_view>{ value }).value_or(fallback);
}

std::optional<double> parseDouble(std::string_view value) {
    return service::utils::decimal(service::utils::trim(value));
}

ruvia::db_expr sortOrderExpression(const ruvia::db_expr& protocolParams) {
    const auto sortText = ruvia::pg_expr::json_get_text(protocolParams, "sort_order");
    const auto numericSortOrder = ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ sortText, ruvia::db_expr::value("") }), "^-?[0-9]{1,9}$"), ruvia::db_expr(sortText).cast(ruvia::db_data_type::integer) } });
    return ruvia::db_expr::coalesce({ numericSortOrder, sql::integer(0) });
}

ruvia::model_array<ruvia::model_string> mqttCardPointIds(const DeviceMqttCardConfiguration& config, MqttPointBindings* bindings, bool canCommand) {
    std::set<std::string, std::less<>> reported;
    const auto& reports = config.get<"reports">();
    if (reports) {
        for (const auto& report : *reports) {
            for (const auto& field : report.get<"pointFields">()) {
                reported.emplace(field.get<"pointId">().view());
            }
        }
    }
    const auto visible = [&](const DeviceCardPoint& point) {
        if (const auto& visibility = config.get<"pointVisibility">(); visibility) {
            if (const auto overrideValue = visibility->get<bool>(point.get<"id">().view()).take_value()) {
                return static_cast<bool>(*overrideValue);
            }
        }
        return point.get<"visible">().value_or(true);
    };
    std::optional<service::utils::JsonValueTemplate> legacyCommand;
    bool legacyCommandInvalid = false;
    const auto acceptsLegacyCommand = [&](const DeviceCardPoint& point) {
        const auto& topic = config.get<"commandTopic">();
        if (!canCommand || !topic || topic->view().empty()) {
            return false;
        }
        const auto& text = config.get<"commandTemplate">();
        if (!text || text->view().empty()) {
            const auto& field = point.get<"field">();
            return field && !field->view().empty();
        }
        if (legacyCommandInvalid) {
            return false;
        }
        if (!legacyCommand) {
            try {
                using Tokens = service::utils::JsonValueTemplate::Tokens;
                legacyCommand.emplace(text->view(), Tokens{}, Tokens{}, false, 16384, 32, Tokens{ "$point:", "$param:" });
            } catch (const std::exception&) {
                legacyCommandInvalid = true;
                return false;
            }
        }
        const auto& name = point.get<"name">();
        return name && legacyCommand->references("$point:" + std::string(name->view()));
    };
    ruvia::model_array<ruvia::model_string> result;
    result.reserve(config.get<"points">().size());
    for (const auto& point : config.get<"points">()) {
        const bool mapped = reports ? reported.contains(point.get<"id">().view())
                                    : point.get<"field">() && !point.get<"field">()->view().empty();
        if (bindings) {
            bindings->emplace(point.get<"id">().view(), MqttPointBinding{ mapped, acceptsLegacyCommand(point) });
        }
        if (mapped && visible(point)) {
            result.emplace_back(point.get<"id">().view());
        }
    }
    if (const auto& derived = config.get<"derivedPoints">(); derived) {
        for (const auto& point : *derived) {
            if (visible(point)) {
                result.emplace_back(point.get<"id">().view());
            }
        }
    }
    return result;
}

std::string_view redisArrayField(const ruvia::redis_value& value, std::size_t index) {
    if (value.kind() != ruvia::redis_value::kind_type::array) {
        return {};
    }
    const auto entries = value.array();
    if (index >= entries.size() || !entries[index].is_string()) {
        return {};
    }
    return entries[index].string();
}

void selectItemColumns(ruvia::db_query_builder<service::entities::DeviceEntity>& target) {
    const auto protocolParams = service::entities::DeviceEntity::column<"protocol_params">("d").to_expr();
    const auto endpoint = service::entities::LinkEntity::column<"endpoint">("l").to_expr();
    const auto protocolConfig = service::entities::DeviceModelEntity::column<"config">("p").to_expr();
    const auto emptyArray = ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
    const auto nullableJsonText = [&](std::string_view key) {
        return ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolParams, key), ruvia::db_expr::value(""));
    };
    const auto numericText = ruvia::pg_expr::json_get_text(protocolParams, "online_timeout");
    const auto numericOnlineTimeout = ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ numericText, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), ruvia::db_expr(numericText).cast(ruvia::db_data_type::integer) } });
    const auto onlineTimeout = ruvia::db_expr::coalesce({ numericOnlineTimeout, sql::integer(300) });
    const auto timezone = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolParams, "timezone"), ruvia::db_expr::value("")), ruvia::db_expr::value(service::message::device::kDefaultTimezone) });
    const auto edgeExecution = service::entities::LinkEntity::column<"execution">("l").to_expr() == "edge";

    ruvia::pg_query functionCount;
    const auto functions = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(service::entities::DeviceModelEntity::column<"config">("p").to_expr(), "funcs"), emptyArray });
    const auto function = ruvia::db_expr::table_column("function", kJsonEachValueColumn);
    const auto elements = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(function, "elements"), emptyArray });
    const auto responseElements = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(function, "responseElements"), emptyArray });
    const auto elementCount = ruvia::db_expr::call("jsonb_array_length", { elements });
    const auto responseElementCount = ruvia::db_expr::call("jsonb_array_length", { responseElements });
    const std::array<ruvia::pg_source_column, 1> sourceColumns7{ { { .name_ = "value" } } };
    functionCount
        .select(ruvia::db_expr::coalesce({ ruvia::db_expr::sum(elementCount + responseElementCount), sql::integer(0) }))
        .from_function(ruvia::db_expr::call("jsonb_array_elements", { functions }), "function", { .columns_ = sourceColumns7 });
    const auto protocolElementCount = ruvia::db_expr::case_when({ { service::entities::DeviceModelEntity::column<"protocol">("p").to_expr() == "Modbus", ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolConfig, "registers"), emptyArray }) }) }, { service::entities::DeviceModelEntity::column<"protocol">("p").to_expr() == "S7", ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolConfig, "areas"), emptyArray }) }) } }, ruvia::db_expr::case_when({ { service::entities::DeviceModelEntity::column<"protocol">("p").to_expr() == "SL651", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(functionCount.query()), sql::integer(0) }) } }, ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolConfig, "points"), emptyArray }) })));

    target.select({ { "id", sql::text(service::entities::DeviceEntity::column<"id">("d").to_expr()) }, service::entities::DeviceEntity::column<"name">("d").select(), { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(protocolParams, "device_code"), ruvia::db_expr::value("") }) }, { "link_id", sql::text(service::entities::DeviceEntity::column<"link_id">("d").to_expr()) }, { "target_id", nullableJsonText("target_id") }, { "protocol_config_id", sql::text(service::entities::DeviceEntity::column<"protocol_config_id">("d").to_expr()) }, { "group_id", sql::text(service::entities::DeviceEntity::column<"group_id">("d").to_expr()) }, service::entities::DeviceEntity::column<"status">("d").select(), { "online_timeout", onlineTimeout }, { "remote_control", DeviceScopeQuery::remoteControlEnabled(protocolParams) }, { "modbus_mode", nullableJsonText("modbus_mode") }, { "slave_id", nullableJsonText("slave_id") }, { "timezone", timezone }, { "heartbeat_mode", ruvia::pg_expr::json_path_text(protocolParams, { "heartbeat", "mode" }) }, { "heartbeat_content", ruvia::pg_expr::json_path_text(protocolParams, { "heartbeat", "content" }) }, { "registration_mode", ruvia::pg_expr::json_path_text(protocolParams, { "registration", "mode" }) }, { "registration_content", ruvia::pg_expr::json_path_text(protocolParams, { "registration", "content" }) }, service::entities::DeviceEntity::column<"remark">("d").coalesce(""), { "created_by", sql::text(service::entities::DeviceEntity::column<"created_by">("d").to_expr()) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::DeviceEntity::column<"created_at">("d").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::DeviceEntity::column<"updated_at">("d").to_expr() }) }, service::entities::LinkEntity::column<"name">("l").coalesce("", "link_name"), { "link_mode", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(endpoint, "mode"), ruvia::db_expr::value("") }) }, service::entities::LinkEntity::column<"protocol">("l").coalesce(""), service::entities::DeviceModelEntity::column<"name">("p").coalesce("", "protocol_name"), service::entities::DeviceModelEntity::column<"protocol">("p").coalesce("", "protocol_type"), { "read_interval", ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolConfig, "readInterval"), ruvia::db_expr::value("")) }, { "storage_policy", ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolConfig, "storagePolicy"), ruvia::db_expr::value("")) }, { "element_count", protocolElementCount }, { "access_rank", DeviceScopeQuery::accessRank("d") }, { "edge_node_id", ruvia::db_expr::case_when({ { edgeExecution, sql::text(service::entities::LinkEntity::column<"edge_node_id">("l").to_expr()) } }) }, service::entities::EdgeNodeEntity::column<"name">("en").coalesce("", "edge_node_name"), service::entities::EdgeNodeEntity::column<"imei">("en").coalesce(""), { "edge_transport", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "transport"), ruvia::db_expr::value("")) } }) }, { "edge_interface", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "interface"), ruvia::db_expr::value("")) } }) }, { "edge_mode", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "mode"), ruvia::db_expr::value("")) } }) }, { "edge_ip", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "ip"), ruvia::db_expr::value("")) } }) }, { "edge_port", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "port"), ruvia::db_expr::value("")) } }) }, { "serial_baud_rate", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "baud_rate"), ruvia::db_expr::value("")) } }) }, { "serial_data_bits", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "data_bits"), ruvia::db_expr::value("")) } }) }, { "serial_stop_bits", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "stop_bits"), ruvia::db_expr::value("")) } }) }, { "serial_parity", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "parity"), ruvia::db_expr::value("")) } }) }, service::entities::DeviceEntity::column<"debug_enabled">("d").select(), { "link_debug_enabled", ruvia::db_expr::coalesce({ service::entities::LinkEntity::column<"debug_enabled">("l").to_expr(), sql::boolean(false) }) }, { "parameters", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolParams, "parameters"), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }) }, { "config", ruvia::db_expr::coalesce({ service::entities::DeviceModelEntity::column<"config">("p").to_expr(), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }) }, { "sort_order", sortOrderExpression(protocolParams) } });
    target.join<service::entities::LinkEntity>(ruvia::db_join_type::left, "l", service::entities::LinkEntity::column<"id">("l") == service::entities::DeviceEntity::column<"link_id">("d"))
        .join<service::entities::EdgeNodeEntity>(ruvia::db_join_type::left, "en", service::entities::EdgeNodeEntity::column<"id">("en") == service::entities::LinkEntity::column<"edge_node_id">("l"))
        .join<service::entities::DeviceModelEntity>(ruvia::db_join_type::inner, "p", service::entities::DeviceModelEntity::column<"device_id">("p") == service::entities::DeviceEntity::column<"id">("d"));
}

DeviceItemDto deviceItem(entities::DeviceDetails&& row, const DeviceActor& actor, MqttPointBindings* bindings = nullptr) {
    auto item = ruvia::from_entity<DeviceItemDto>(std::move(row));
    item.set<"debugEnabled">(row.get<"debug_enabled">());
    item.set<"linkDebugEnabled">(row.get<"link_debug_enabled">());
    item.set<"deviceCode">(std::move(row).take<"device_code">());
    item.set<"linkId">(std::move(row).take<"link_id">());
    if (!row.is_null<"target_id">()) {
        item.set<"targetId">(std::move(row).take<"target_id">());
    }
    item.set<"protocolConfigId">(std::move(row).take<"protocol_config_id">());
    if (!row.is_null<"group_id">()) {
        item.set<"groupId">(std::move(row).take<"group_id">());
    }
    item.set<"sortOrder">(row.get<"sort_order">());
    item.set<"onlineTimeout">(row.get<"online_timeout">());
    item.set<"remoteControl">(row.get<"remote_control">());
    if (!row.is_null<"modbus_mode">()) {
        item.set<"modbusMode">(std::move(row).take<"modbus_mode">());
    }
    if (!row.is_null<"slave_id">()) {
        item.set<"slaveId">(row.get<"slave_id">());
    }
    {
        DevicePacketDto heartbeat{};
        if (!row.is_null<"heartbeat_mode">()) {
            heartbeat.set<"mode">(std::move(row).take<"heartbeat_mode">());
        }
        if (!row.is_null<"heartbeat_content">()) {
            heartbeat.set<"content">(std::move(row).take<"heartbeat_content">());
        }
        item.set<"heartbeat">(std::move(heartbeat));
    }
    if (row.is_null<"edge_node_id">()) {
        DevicePacketDto registration{};
        if (!row.is_null<"registration_mode">()) {
            registration.set<"mode">(std::move(row).take<"registration_mode">());
        }
        if (!row.is_null<"registration_content">()) {
            registration.set<"content">(std::move(row).take<"registration_content">());
        }
        item.set<"registration">(std::move(registration));
    }
    item.set<"createdBy">(std::move(row).take<"created_by">());
    item.set<"createdAt">(std::move(row).take<"created_at">());
    item.set<"updatedAt">(std::move(row).take<"updated_at">());
    item.set<"linkName">(std::move(row).take<"link_name">());
    item.set<"linkMode">(std::move(row).take<"link_mode">());
    item.set<"linkProtocol">(std::move(row).take<"protocol">());
    item.set<"protocolName">(std::move(row).take<"protocol_name">());
    item.set<"protocolType">(std::move(row).take<"protocol_type">());
    if (!row.is_null<"read_interval">()) {
        if (const auto value = parseDouble(row.get<"read_interval">())) {
            item.set<"readInterval">(*value);
        }
    }
    if (!row.is_null<"storage_policy">()) {
        item.set<"storagePolicy">(std::move(row).take<"storage_policy">());
    }
    const auto capabilities = DeviceAccessPolicy::capabilities(
        actor,
        DeviceAccessPolicy::rank(row.get<"access_rank">()),
        row.get<"remote_control">()
    );
    const auto setParameterDefinitions = [&item](auto& config) {
        if (auto identity = std::move(config).template take<"identityProperty">()) {
            item.set<"identityProperty">(std::move(*identity));
        }
        if (auto definitions = std::move(config).template take<"parameters">()) {
            item.set<"parameterDefinitions">(std::move(*definitions));
        }
    };
    if (item.get<"protocolType">()->view() == "MQTT") {
        auto config = ruvia::parse_json<DeviceMqttCardConfiguration>(row.get<"config">()).value();
        auto points = mqttCardPointIds(config, bindings, capabilities.canCommand);
        item.set<"elementCount">(points.size()).set<"cardPointIds">(std::move(points));
        setParameterDefinitions(config);
    } else {
        auto config = ruvia::parse_json<service::protocol::DeviceParameterConfiguration>(row.get<"config">()).value();
        setParameterDefinitions(config);
        item.set<"elementCount">(row.get<"element_count">());
    }
    item.set<"connected">(false);
    item.set<"connectionState">("disconnected");
    item.set<"runtimeState">("offline");
    item.set<"elements">(ruvia::model_boxed_array<DeviceElementDto>{});
    item.set<"canEdit">(capabilities.canEdit);
    item.set<"canDelete">(capabilities.canDelete);
    item.set<"canShare">(capabilities.canShare);
    item.set<"canCommand">(capabilities.canCommand);
    item.set<"accessLevel">(capabilities.accessLevel);
    if (!row.is_null<"edge_node_id">()) {
        item.set<"edgeNodeId">(std::move(row).take<"edge_node_id">());
        item.set<"edgeNodeName">(std::move(row).take<"edge_node_name">());
        item.set<"edgeNodeImei">(std::move(row).take<"imei">());
    }
    if (!row.is_null<"edge_transport">()) {
        item.set<"edgeTransport">(std::move(row).take<"edge_transport">());
    }
    if (!row.is_null<"edge_interface">()) {
        item.set<"edgeInterface">(std::move(row).take<"edge_interface">());
    }
    if (!row.is_null<"edge_mode">()) {
        item.set<"edgeMode">(std::move(row).take<"edge_mode">());
    }
    if (!row.is_null<"edge_ip">()) {
        item.set<"edgeIp">(std::move(row).take<"edge_ip">());
    }
    if (!row.is_null<"edge_port">()) {
        item.set<"edgePort">(row.get<"edge_port">());
    }
    if (!row.is_null<"serial_baud_rate">()) {
        item.set<"serialBaudRate">(row.get<"serial_baud_rate">());
    }
    if (!row.is_null<"serial_data_bits">()) {
        item.set<"serialDataBits">(row.get<"serial_data_bits">());
    }
    if (!row.is_null<"serial_stop_bits">()) {
        item.set<"serialStopBits">(row.get<"serial_stop_bits">());
    }
    if (!row.is_null<"serial_parity">()) {
        item.set<"serialParity">(std::move(row).take<"serial_parity">());
    }
    return item;
}

template <typename Item>
void applyRuntime(Item& item, bool connected, const service::message::telemetry::LiveDevice* live, std::int64_t now) {
    if (live && live->lastReportAtMs > 0) {
        item.template set<"reportTime">(service::common::utcTimestampFromMilliseconds(live->lastReportAtMs));
    }
    item.template set<"connected">(connected);
    item.template set<"connectionState">(
        connected ? "connected" : "disconnected"
    );
    // 可路由状态与采集活跃度互不推断；断线不清除已提交的上报。
    const bool online = live && live->online(now);
    item.template set<"runtimeState">(online ? "online" : "offline");
    if (!online) {
        item.template set<"runtimeReason">(live && live->lastReportAtMs > 0 ? "data_stale" : "no_data");
    }
}

// 会话与子设备投影必须在一个原子读中配对。空数组表示新会话尚未报告状态。
constexpr std::string_view kReadEdgeStatus = R"lua(
local session=redis.call('GET',KEYS[1])
if not session then return 0 end
if redis.call('HGET',KEYS[2],'session') ~= session then return {} end
return redis.call('HMGET',KEYS[2],'state','reason','client_count','last_activity_at_ms')
)lua";

template <typename Item>
void applyEdgeRuntime(Item& item, const ruvia::redis_value& reply, bool nodeConnected) {
    if (!nodeConnected || (reply.is_integer() && reply.integer() == 0)) {
        item.template set<"connected">(false);
        item.template set<"connectionState">("disconnected");
        EdgeStatusDto status{};
        status.set<"state">("offline");
        status.set<"reason">("边缘节点离线");
        item.template set<"edgeStatus">(std::move(status));
        return;
    }
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        throw std::runtime_error("invalid edge device status reply");
    }
    const auto lastActivity = redisArrayField(reply, 3);
    auto state = redisArrayField(reply, 0);
    if (state.empty()) {
        state = "connecting";
    }
    const bool connected = state == "connected" || state == "online";
    item.template set<"connected">(connected);
    item.template set<"connectionState">(
        connected ? "connected" : "disconnected"
    );
    EdgeStatusDto status{};
    status.set<"state">(state);
    const auto reason = redisArrayField(reply, 1);
    if (!reason.empty()) {
        status.set<"reason">(reason);
    }
    const auto clientCount = redisArrayField(reply, 2);
    if (!clientCount.empty()) {
        status.set<"clientCount">(toInt(clientCount));
    }
    if (!lastActivity.empty()) {
        const auto milliseconds = toInt(lastActivity);
        if (milliseconds > 0) {
            status.set<"lastActivityAt">(
                service::common::utcTimestampFromMilliseconds(milliseconds)
            );
        }
    }
    item.template set<"edgeStatus">(std::move(status));
}

template <typename Item>
void applyLatestElements(Item& item, const service::message::telemetry::LiveDevice& live) {
    ruvia::model_boxed_array<DeviceElementDto> dtos{};
    dtos.reserve(live.points.size());
    for (const auto& element : live.points) {
        auto& dto = dtos.emplace_back();
        dto.set<"id">(element.id)
            .set<"value">(service::message::telemetry::latestPointText(element))
            .set<"visible">(element.visible())
            .set<"scale">(1.0)
            .set<"decimals">(element.decimals)
            .set<"name">(element.name())
            .set<"unit">(element.unit())
            .set<"quality">(element.reading ? element.reading.quality() : "missing");
        if (!element.dataType().empty()) {
            dto.set<"dataType">(element.dataType());
        }
        if (!element.group.empty()) {
            dto.set<"group">(element.group);
        }
        if (!element.encode.empty()) {
            dto.set<"encode">(element.encode);
        }
    }
    item.template set<"elements">(std::move(dtos));
}

template <typename Items>
ruvia::task<service::common::Result<void>> fillLatest(service::middleware::RequestContext& c, Items& items, common::LiveSubscription* subscription, const std::vector<std::string>* checked) {
    const auto edgeTcp = [](const auto& item) {
        const auto& transport = item.template get<"edgeTransport">();
        return item.template get<"edgeNodeId">() && transport && transport->view() == "tcp";
    };
    std::optional<ruvia::redis_pipeline> pipeline;
    std::vector<std::string_view> ids;
    ids.reserve(items.size());
    for (const auto& item : items) {
        const auto id = item.template get<"id">()->view();
        ids.push_back(id);
        if (edgeTcp(item)) {
            if (!pipeline) {
                pipeline.emplace(redis(c).pipeline());
            }
            const auto node = item.template get<"edgeNodeId">()->view();
            const auto session = service::message::edge::sessionKey(node);
            const auto status = service::message::edge::deviceStatusKey(node, id);
            const std::string_view keys[]{ session, status };
            static const ruvia::redis_script script{ kReadEdgeStatus };
            pipeline->eval_script(script, keys);
        }
    }
    if (subscription) {
        subscription->updateVisible(ids, checked);
    }
    if (ids.empty()) {
        co_return service::common::Result<void>{};
    }
    std::vector<ruvia::redis_value> replies;
    if (pipeline) {
        replies = co_await std::move(*pipeline).exec();
    }
    const auto collector = common::tryPort<common::CollectorPort>(c, "Collector port is not registered");
    if (!collector) {
        co_return service::common::err(collector.error());
    }
    const auto telemetry = common::tryPort<common::TelemetryPort>(c, "Telemetry port is not registered");
    if (!telemetry) {
        co_return service::common::err(telemetry.error());
    }
    const auto snapshots = co_await (*telemetry)->readLive(c.connection(), ids);
    const auto now = service::message::utcNowMilliseconds();
    std::size_t index = 0;
    std::size_t row = 0;
    for (auto& item : items) {
        const auto& live = snapshots[row];
        const bool connected = !item.template get<"edgeNodeId">() && (*collector)->connected(ids[row]);
        ++row;
        applyRuntime(item, connected, live.get(), now);
        if (live) {
            applyLatestElements(item, *live);
        }
        if (edgeTcp(item)) {
            const auto edge = common::tryPort<common::EdgeNodePort>(c, "Edge operation port is not registered");
            if (!edge) {
                co_return service::common::err(edge.error());
            }
            applyEdgeRuntime(item, replies[index++], (*edge)->connected(item.template get<"edgeNodeId">()->view()));
        }
    }
    co_return service::common::Result<void>{};
}

} // namespace

ruvia::task<service::common::Result<DevicePageDataDto>> DeviceQueryService::list(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds, common::LiveSubscription* subscription) {
    DevicePageDataDto result{};
    const auto ids = onlyIds ? service::common::changeUuids(*onlyIds) : std::vector<ruvia::uuid>{};
    if (onlyIds && ids.empty()) {
        result.set<"list">(ruvia::model_boxed_array<DeviceItemDto>{}).set<"total">(0);
        co_return result;
    }
    const auto actor = co_await DeviceAccessService::actor(c);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    const auto database = onlyIds ? db(c).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot) : db(c);
    auto queryBuilder = DeviceScopeQuery::visibleDevices(database, *actor, "d");
    selectItemColumns(queryBuilder);
    queryBuilder.order_by(service::entities::DeviceEntity::column<"group_id">("d").to_expr(), ruvia::order_direction::asc, ruvia::db_nulls_order::last).add_order_by(sortOrderExpression(service::entities::DeviceEntity::column<"protocol_params">("d").to_expr())).add_order_by(service::entities::DeviceEntity::column<"created_at">("d").asc()).add_order_by(service::entities::DeviceEntity::column<"id">("d").asc());
    if (onlyIds) {
        queryBuilder.and_where(service::entities::DeviceEntity::column<"id">("d").in(ids));
    }
    ruvia::model_boxed_array<DeviceItemDto> items{};
    {
        auto rows = co_await queryBuilder.get_many<entities::DeviceDetails>();
        items.reserve(rows.size());
        for (auto& row : rows) {
            items.emplace_back(deviceItem(std::move(row), *actor));
        }
    }
    if (auto filled = co_await fillLatest(c, items, subscription, onlyIds); !filled) {
        co_return service::common::err(std::move(filled.error()));
    }
    result.set<"total">(static_cast<std::int64_t>(items.size())).set<"list">(std::move(items));
    co_return result;
}

ruvia::task<service::common::Result<DeviceRealtimePageDto>> DeviceQueryService::realtime(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds, RealtimeView view, common::LiveSubscription& subscription) {
    DeviceRealtimePageDto result{};
    const auto ids = onlyIds ? service::common::changeUuids(*onlyIds) : std::vector<ruvia::uuid>{};
    if (onlyIds && ids.empty()) {
        result.set<"list">(ruvia::model_boxed_array<DeviceRealtimeDto>{}).set<"total">(0);
        co_return result;
    }
    const auto actor = co_await DeviceAccessService::actor(c);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    const auto database = onlyIds ? db(c).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot) : db(c);
    auto queryBuilder = DeviceScopeQuery::visibleDevices(database, *actor, "d");
    const auto executionIsEdge = service::entities::LinkEntity::column<"execution">("l").to_expr() == "edge";

    using Link = service::entities::LinkEntity;
    const auto collectorModbus = (Link::column<"execution">("l").to_expr() == "collector") && (Link::column<"protocol">("l").to_expr() == "Modbus");
    const auto requiresRoute = view == RealtimeView::ModbusGateway ? ruvia::db_expr::coalesce({ collectorModbus, ruvia::db_expr::value(false) }) : ruvia::db_expr::value(false);
    queryBuilder.select({ { "id", sql::text(service::entities::DeviceEntity::column<"id">("d").to_expr()) }, { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(service::entities::DeviceEntity::column<"protocol_params">("d").to_expr(), "device_code"), ruvia::db_expr::value("") }) }, { "remote_control", DeviceScopeQuery::remoteControlEnabled(service::entities::DeviceEntity::column<"protocol_params">("d").to_expr()) }, { "access_rank", DeviceScopeQuery::accessRank("d") }, { "edge_node_id", ruvia::db_expr::case_when({ { executionIsEdge, sql::text(Link::column<"edge_node_id">("l").to_expr()) } }) }, { "edge_transport", ruvia::db_expr::case_when({ { executionIsEdge, ruvia::pg_expr::json_get_text(Link::column<"endpoint">("l").to_expr(), "transport") } }) }, { "requires_route", requiresRoute } }).join<Link>(ruvia::db_join_type::left, "l", Link::column<"id">("l") == service::entities::DeviceEntity::column<"link_id">("d")).order_by(service::entities::DeviceEntity::column<"id">("d").asc());
    if (onlyIds) {
        queryBuilder.and_where(service::entities::DeviceEntity::column<"id">("d").in(ids));
    }
    if (view == RealtimeView::ModbusGateway) {
        const auto status = service::entities::DeviceEntity::column<"status">("d").to_expr();
        queryBuilder.and_where(status == ruvia::db_expr::value("enabled"));
    }
    auto rows = co_await queryBuilder.get_many<entities::DeviceRealtime>();
    ruvia::model_boxed_array<DeviceRealtimeDto> items{};
    items.reserve(rows.size());
    for (auto& row : rows) {
        const auto capabilities = DeviceAccessPolicy::capabilities(
            *actor,
            DeviceAccessPolicy::rank(row.get<"access_rank">()),
            row.get<"remote_control">()
        );
        auto& item = items.emplace_back(ruvia::from_entity<DeviceRealtimeDto>(std::move(row)));
        item.set<"deviceCode">(std::move(row).take<"device_code">())
            .set<"connected">(false)
            .set<"connectionState">("disconnected")
            .set<"runtimeState">("offline")
            .set<"elements">(ruvia::model_boxed_array<DeviceElementDto>{})
            .set<"canEdit">(capabilities.canEdit)
            .set<"canDelete">(capabilities.canDelete)
            .set<"canShare">(capabilities.canShare)
            .set<"canCommand">(capabilities.canCommand)
            .set<"accessLevel">(capabilities.accessLevel);
        if (!row.is_null<"edge_node_id">()) {
            item.set<"edgeNodeId">(std::move(row).take<"edge_node_id">());
        }
        if (!row.is_null<"edge_transport">()) {
            item.set<"edgeTransport">(std::move(row).take<"edge_transport">());
        }
    }
    if (auto filled = co_await fillLatest(c, items, &subscription, onlyIds); !filled) {
        co_return service::common::err(std::move(filled.error()));
    }
    // 网关不能用上一个 Collector 的缓存宣告 Modbus 就绪；Edge 串口等仍按遥测窗口判断。
    if (view == RealtimeView::ModbusGateway) {
        for (std::size_t i = 0; i < rows.size(); ++i) {
            auto& item = items[i];
            if (rows[i].get<"requires_route">() && !*item.get<"connected">()) {
                item.set<"runtimeState">("offline").set<"runtimeReason">("no_connection");
            }
        }
    }
    result.set<"list">(std::move(items)).set<"total">(static_cast<std::int64_t>(rows.size()));
    co_return result;
}

ruvia::task<std::vector<std::string>> DeviceQueryService::devicesReferencing(
    service::middleware::RequestContext& c,
    const std::vector<std::string>& linkIds,
    const std::vector<std::string>& protocolConfigIds,
    const std::vector<std::string>& edgeNodeIds,
    const std::vector<std::string>& groupIds
) {
    using Device = service::entities::DeviceEntity;
    using Group = service::entities::DeviceGroupEntity;
    const auto links = service::common::changeUuids(linkIds);
    const auto protocols = service::common::changeUuids(protocolConfigIds);
    const auto nodes = service::common::changeUuids(edgeNodeIds);
    const auto groups = service::common::changeUuids(groupIds);
    if (links.empty() && protocols.empty() && nodes.empty() && groups.empty()) {
        co_return std::vector<std::string>{};
    }
    auto queryBuilder = db(c).with_statement_policy(ruvia::db_statement_policy::unnamed_one_shot).repository<Device>().query_builder("d");
    ruvia::db_predicate matches;
    if (!links.empty()) {
        matches.or_where(Device::column<"link_id">("d").in(links));
    }
    if (!protocols.empty()) {
        matches.or_where(Device::column<"protocol_config_id">("d").in(protocols));
    }
    if (!nodes.empty()) {
        matches.or_where(service::entities::LinkEntity::column<"edge_node_id">("l").in(nodes));
    }
    if (!groups.empty()) {
        ruvia::db_query roots;
        roots.select(Group::column<"id">("root").to_expr())
            .from(Group::table_name(), "root")
            .where(Group::column<"id">("root").in(groups));
        ruvia::db_query children;
        children.select(Group::column<"id">("child").to_expr())
            .from(Group::table_name(), "child")
            .join(ruvia::db_join_type::inner, "changed_group", "parent", ruvia::db_expr::table_column("parent", "id") == Group::column<"parent_id">("child").to_expr());
        roots.combine(ruvia::db_set_operation::union_, children);

        const std::array<ruvia::borrowed_text, 1> sourceColumns5{ { "id" } };
        queryBuilder.with("changed_group", roots, { .recursive_ = true, .columns_ = sourceColumns5 });
        ruvia::db_query subtree;
        subtree.select(ruvia::db_expr::column("id")).from("changed_group");
        matches.or_where(Device::column<"group_id">("d").in(subtree));
    }
    queryBuilder.select({ { "id", sql::text(Device::column<"id">("d").to_expr()) } }).join<service::entities::LinkEntity>(ruvia::db_join_type::left, "l", service::entities::LinkEntity::column<"id">("l") == Device::column<"link_id">("d")).where(Device::column<"deleted_at">("d").is_null() && matches);
    co_return co_await queryBuilder.get_scalars<std::string>();
}

ruvia::task<service::common::Result<DeviceItemDto>> DeviceQueryService::load(service::middleware::RequestContext& c, std::string_view id, MqttPointBindings* bindings) {
    const auto actor = co_await DeviceAccessService::actor(c);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    auto queryBuilder = DeviceScopeQuery::visibleDevices(db(c), *actor, "d");
    selectItemColumns(queryBuilder);
    queryBuilder.where(service::entities::DeviceEntity::column<"id">("d").to_expr() == sql::uuid(id));
    auto row = co_await queryBuilder.get_first<entities::DeviceDetails>();
    if (!row) {
        co_return service::common::err(18001, "设备不存在", 404);
    }
    auto item = deviceItem(std::move(*row), *actor, bindings);
    if (auto io = co_await DeviceExternalIoService::load(db(c).repository<service::entities::ExternalIoSourceEntity>(), id)) {
        item.set<"externalIo">(std::move(*io));
    }
    std::span items{ &item, 1 };
    if (auto filled = co_await fillLatest(c, items, nullptr, nullptr); !filled) {
        co_return service::common::err(std::move(filled.error()));
    }
    co_return item;
}

ruvia::task<service::common::Result<ruvia::model_boxed_array<DeviceOptionDto>>> DeviceQueryService::options(service::middleware::RequestContext& c) {
    const auto actor = co_await DeviceAccessService::actor(c);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    auto queryBuilder = DeviceScopeQuery::visibleDevices(db(c), *actor, "d");

    using Device = service::entities::DeviceEntity;
    const auto params = Device::column<"protocol_params">("d").to_expr();
    queryBuilder.select({ { "id", sql::text(Device::column<"id">("d").to_expr()) }, Device::column<"name">("d").select(), { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(params, "device_code"), ruvia::db_expr::value("") }) }, { "remote_control", DeviceScopeQuery::remoteControlEnabled(params) }, { "access_rank", DeviceScopeQuery::accessRank("d") } })
        .where(Device::column<"status">("d").to_expr() == ruvia::db_expr::value("enabled"))
        .order_by(Device::column<"name">("d").asc());
    const auto rows = co_await queryBuilder.get_raw_many();
    ruvia::model_boxed_array<DeviceOptionDto> result{};
    result.reserve(rows.size());
    rows.for_each_borrowed<entities::DeviceOption>([&](const ruvia::db_projection_view<entities::DeviceOption>& row) {
        const auto capabilities = DeviceAccessPolicy::capabilities(
            *actor,
            DeviceAccessPolicy::rank(row.get<"access_rank">()),
            row.get<"remote_control">()
        );
        result.emplace_back()
            .set<"id">(row.get<"id">())
            .set<"name">(row.get<"name">())
            .set<"deviceCode">(row.get<"device_code">())
            .set<"canEdit">(capabilities.canEdit)
            .set<"canDelete">(capabilities.canDelete)
            .set<"canShare">(capabilities.canShare)
            .set<"canCommand">(capabilities.canCommand)
            .set<"accessLevel">(capabilities.accessLevel);
    });
    co_return result;
}

} // namespace service::device
