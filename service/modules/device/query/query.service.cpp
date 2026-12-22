#include "service/modules/device/query/query.service.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <optional>
#include <set>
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
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/collector/collector.message.h"
#include "service/common/database/expression.h"
#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/telemetry/defaults.h"
#include "service/common/telemetry/telemetry.message.h"
#include "service/common/types/timestamp.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/modules/device/access/access.service.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/external_io/external_io.service.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
#include "service/utils/text.h"

namespace service::device {

const DeviceCommandPort& deviceCommandPort(service::middleware::RequestContext& c) {
    const auto& port = c.worker_state<DeviceCommandPort>();
    if (port.statuses == nullptr || port.fillOperations == nullptr) {
        service::common::fail(service::common::kServerErrorCode, "设备命令能力未装配", 500);
    }
    return port;
}

namespace {

namespace sql = service::common::database;

constexpr std::string_view kJsonEachValueColumn = "value";

// Native MQTT points not bound to any report, with legacy-command eligibility.
using MqttUnreportedPoints = std::map<std::string, std::pair<bool, bool>, std::less<>>;

std::int64_t toInt(std::string_view value, std::int64_t fallback = 0) {
    return service::utils::parseInt64(std::optional<std::string_view>{ value }).value_or(fallback);
}

std::optional<double> parseDouble(std::string_view value) {
    return service::utils::decimal(service::utils::trim(value));
}

double toDouble(std::string_view value, double fallback = 0) {
    return parseDouble(value).value_or(fallback);
}

ruvia::db_expr sortOrderExpression(const ruvia::db_expr& protocolParams) {
    const auto sortText = ruvia::pg_expr::json_get_text(protocolParams, "sort_order");
    const auto numericSortOrder = ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ sortText, ruvia::db_expr::value("") }), "^-?[0-9]{1,9}$"), ruvia::db_expr(sortText).cast(ruvia::db_data_type::integer) } });
    return ruvia::db_expr::coalesce({ numericSortOrder, sql::integer(0) });
}

std::vector<std::string> mqttCardPointIds(std::string_view wire, MqttUnreportedPoints* unreported, bool canCommand) {
    const auto config = std::move(ruvia::parse_json<DeviceMqttCardConfiguration>(wire)).value();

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
    std::vector<std::string> result;
    for (const auto& point : config.get<"points">()) {
        const bool mapped = reports ? reported.contains(point.get<"id">().view())
                                    : point.get<"field">() && !point.get<"field">()->view().empty();
        if (unreported) {
            unreported->emplace(point.get<"id">().view(), std::pair{ mapped, acceptsLegacyCommand(point) });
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

std::optional<std::string> jsonString(const ruvia::json_value& object, std::string_view field) {
    const auto value = object.get<ruvia::model_string>(field).take_value();
    if (!value) {
        return std::nullopt;
    }
    return std::string(value->view());
}

std::int64_t jsonInt(const ruvia::json_value& object, std::string_view field, std::int64_t fallback) {
    if (const auto value = object.get<std::int64_t>(field).take_value()) {
        return static_cast<std::int64_t>(*value);
    }
    const auto raw = object.get<ruvia::json_value>(field).take_value();
    if (!raw) {
        return fallback;
    }
    return service::utils::parseInt64(std::optional<std::string_view>{ raw->view() }).value_or(fallback);
}

double jsonDouble(const ruvia::json_value& object, std::string_view field, double fallback) {
    const auto raw = object.get<ruvia::json_value>(field).take_value();
    if (!raw) {
        return fallback;
    }
    return toDouble(raw->view(), fallback);
}

void selectItemColumns(ruvia::db_query_builder<entities::DeviceEntity>& target) {
    const auto protocolParams = entities::DeviceEntity::column<"protocol_params">("d").to_expr();
    const auto endpoint = service::link::entities::LinkEntity::column<"endpoint">("l").to_expr();
    const auto protocolConfig = entities::DeviceModelEntity::column<"config">("p").to_expr();
    const auto emptyArray = ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
    const auto nullableJsonText = [&](std::string_view key) {
        return ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolParams, key), ruvia::db_expr::value(""));
    };
    const auto numericText = ruvia::pg_expr::json_get_text(protocolParams, "online_timeout");
    const auto numericOnlineTimeout = ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ numericText, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), ruvia::db_expr(numericText).cast(ruvia::db_data_type::integer) } });
    const auto onlineTimeout = ruvia::db_expr::coalesce({ numericOnlineTimeout, sql::integer(300) });
    const auto timezone = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolParams, "timezone"), ruvia::db_expr::value("")), ruvia::db_expr::value(service::message::device::kDefaultTimezone) });
    const auto edgeExecution = service::link::entities::LinkEntity::column<"execution">("l").to_expr() == "edge";

    ruvia::pg_query functionCount;
    const auto functions = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(entities::DeviceModelEntity::column<"config">("p").to_expr(), "funcs"), emptyArray });
    const auto function = ruvia::db_expr::table_column("function", kJsonEachValueColumn);
    const auto elements = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(function, "elements"), emptyArray });
    const auto responseElements = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(function, "responseElements"), emptyArray });
    const auto elementCount = ruvia::db_expr::call("jsonb_array_length", { elements });
    const auto responseElementCount = ruvia::db_expr::call("jsonb_array_length", { responseElements });
    const std::array<ruvia::pg_source_column, 1> sourceColumns7{ { { .name_ = "value" } } };
    functionCount
        .select(ruvia::db_expr::coalesce({ ruvia::db_expr::sum(elementCount + responseElementCount), sql::integer(0) }))
        .from_function(ruvia::db_expr::call("jsonb_array_elements", { functions }), "function", { .columns_ = sourceColumns7 });
    const auto protocolElementCount = ruvia::db_expr::case_when({ { entities::DeviceModelEntity::column<"protocol">("p").to_expr() == "Modbus", ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolConfig, "registers"), emptyArray }) }) }, { entities::DeviceModelEntity::column<"protocol">("p").to_expr() == "S7", ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolConfig, "areas"), emptyArray }) }) } }, ruvia::db_expr::case_when({ { entities::DeviceModelEntity::column<"protocol">("p").to_expr() == "SL651", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(functionCount.query()), sql::integer(0) }) } }, ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolConfig, "points"), emptyArray }) })));

    target.select({ { "id", sql::text(entities::DeviceEntity::column<"id">("d").to_expr()) }, entities::DeviceEntity::column<"name">("d").select(), { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(protocolParams, "device_code"), ruvia::db_expr::value("") }) }, { "link_id", sql::text(entities::DeviceEntity::column<"link_id">("d").to_expr()) }, { "target_id", nullableJsonText("target_id") }, { "protocol_config_id", sql::text(entities::DeviceEntity::column<"protocol_config_id">("d").to_expr()) }, { "group_id", sql::text(entities::DeviceEntity::column<"group_id">("d").to_expr()) }, entities::DeviceEntity::column<"status">("d").select(), { "online_timeout", onlineTimeout }, { "remote_control", DeviceAccessService::remoteControlEnabled(protocolParams) }, { "modbus_mode", nullableJsonText("modbus_mode") }, { "slave_id", nullableJsonText("slave_id") }, { "timezone", timezone }, { "heartbeat_mode", ruvia::pg_expr::json_path_text(protocolParams, { "heartbeat", "mode" }) }, { "heartbeat_content", ruvia::pg_expr::json_path_text(protocolParams, { "heartbeat", "content" }) }, { "registration_mode", ruvia::pg_expr::json_path_text(protocolParams, { "registration", "mode" }) }, { "registration_content", ruvia::pg_expr::json_path_text(protocolParams, { "registration", "content" }) }, entities::DeviceEntity::column<"remark">("d").coalesce(""), { "created_by", sql::text(entities::DeviceEntity::column<"created_by">("d").to_expr()) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::DeviceEntity::column<"created_at">("d").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::DeviceEntity::column<"updated_at">("d").to_expr() }) }, service::link::entities::LinkEntity::column<"name">("l").coalesce("", "link_name"), { "link_mode", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(endpoint, "mode"), ruvia::db_expr::value("") }) }, service::link::entities::LinkEntity::column<"protocol">("l").coalesce(""), entities::DeviceModelEntity::column<"name">("p").coalesce("", "protocol_name"), entities::DeviceModelEntity::column<"protocol">("p").coalesce("", "protocol_type"), { "read_interval", ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolConfig, "readInterval"), ruvia::db_expr::value("")) }, { "storage_policy", ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolConfig, "storagePolicy"), ruvia::db_expr::value("")) }, { "element_count", protocolElementCount }, { "access_rank", ruvia::db_expr::table_column("d", kAccessRankColumn) }, { "edge_node_id", ruvia::db_expr::case_when({ { edgeExecution, sql::text(service::link::entities::LinkEntity::column<"edge_node_id">("l").to_expr()) } }) }, service::edge_node::entities::EdgeNodeEntity::column<"name">("en").coalesce("", "edge_node_name"), service::edge_node::entities::EdgeNodeEntity::column<"imei">("en").coalesce(""), { "edge_transport", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "transport"), ruvia::db_expr::value("")) } }) }, { "edge_interface", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "interface"), ruvia::db_expr::value("")) } }) }, { "edge_mode", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "mode"), ruvia::db_expr::value("")) } }) }, { "edge_ip", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "ip"), ruvia::db_expr::value("")) } }) }, { "edge_port", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "port"), ruvia::db_expr::value("")) } }) }, { "serial_baud_rate", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "baud_rate"), ruvia::db_expr::value("")) } }) }, { "serial_data_bits", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "data_bits"), ruvia::db_expr::value("")) } }) }, { "serial_stop_bits", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "stop_bits"), ruvia::db_expr::value("")) } }) }, { "serial_parity", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "parity"), ruvia::db_expr::value("")) } }) }, entities::DeviceEntity::column<"debug_enabled">("d").select(), { "link_debug_enabled", ruvia::db_expr::coalesce({ service::link::entities::LinkEntity::column<"debug_enabled">("l").to_expr(), sql::boolean(false) }) }, { "parameters", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolParams, "parameters"), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }) }, { "config", ruvia::db_expr::coalesce({ entities::DeviceModelEntity::column<"config">("p").to_expr(), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }) }, { "sort_order", sortOrderExpression(protocolParams) } });
    target.from_cte("scoped_device")
        .join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", service::link::entities::LinkEntity::column<"id">("l") == entities::DeviceEntity::column<"link_id">("d"))
        .join<service::edge_node::entities::EdgeNodeEntity>(ruvia::db_join_type::left, "en", service::edge_node::entities::EdgeNodeEntity::column<"id">("en") == service::link::entities::LinkEntity::column<"edge_node_id">("l"))
        .join<entities::DeviceModelEntity>(ruvia::db_join_type::inner, "p", entities::DeviceModelEntity::column<"device_id">("p") == entities::DeviceEntity::column<"id">("d"));
}

void fillItem(DeviceItemDto& item, const entities::DeviceDetails& row, const DeviceActor& actor, MqttUnreportedPoints* unreported = nullptr) {
    item.set<"parameters">(std::move(ruvia::json_object::parse(row.get<"parameters">())).value());
    auto parameterConfig = std::move(ruvia::parse_json<service::protocol::DeviceParameterConfiguration>(row.get<"config">())).value();
    if (parameterConfig.get<"identityProperty">()) {
        item.set<"identityProperty">(*parameterConfig.get<"identityProperty">());
    }
    if (parameterConfig.get<"parameters">()) {
        item.set<"parameterDefinitions">(*std::move(parameterConfig).take<"parameters">());
    }
    item.set<"id">(row.get<"id">());
    item.set<"name">(row.get<"name">());
    item.set<"debugEnabled">(row.get<"debug_enabled">());
    item.set<"linkDebugEnabled">(row.get<"link_debug_enabled">());
    item.set<"deviceCode">(row.get<"device_code">());
    item.set<"linkId">(row.get<"link_id">());
    if (!row.is_null<"target_id">()) {
        item.set<"targetId">(row.get<"target_id">());
    }
    item.set<"protocolConfigId">(row.get<"protocol_config_id">());
    if (!row.is_null<"group_id">()) {
        item.set<"groupId">(row.get<"group_id">());
    }
    item.set<"sortOrder">(row.get<"sort_order">());
    item.set<"status">(row.get<"status">());
    item.set<"onlineTimeout">(row.get<"online_timeout">());
    item.set<"remoteControl">(row.get<"remote_control">());
    if (!row.is_null<"modbus_mode">()) {
        item.set<"modbusMode">(row.get<"modbus_mode">());
    }
    if (!row.is_null<"slave_id">()) {
        item.set<"slaveId">(row.get<"slave_id">());
    }
    item.set<"timezone">(row.get<"timezone">());
    {
        DevicePacketDto heartbeat{};
        if (!row.is_null<"heartbeat_mode">()) {
            heartbeat.set<"mode">(row.get<"heartbeat_mode">());
        }
        if (!row.is_null<"heartbeat_content">()) {
            heartbeat.set<"content">(row.get<"heartbeat_content">());
        }
        item.set<"heartbeat">(std::move(heartbeat));
    }
    if (row.is_null<"edge_node_id">()) {
        DevicePacketDto registration{};
        if (!row.is_null<"registration_mode">()) {
            registration.set<"mode">(row.get<"registration_mode">());
        }
        if (!row.is_null<"registration_content">()) {
            registration.set<"content">(row.get<"registration_content">());
        }
        item.set<"registration">(std::move(registration));
    }
    item.set<"remark">(row.get<"remark">());
    item.set<"createdBy">(row.get<"created_by">());
    item.set<"createdAt">(row.get<"created_at">());
    item.set<"updatedAt">(row.get<"updated_at">());
    item.set<"linkName">(row.get<"link_name">());
    item.set<"linkMode">(row.get<"link_mode">());
    item.set<"linkProtocol">(row.get<"protocol">());
    item.set<"protocolName">(row.get<"protocol_name">());
    item.set<"protocolType">(row.get<"protocol_type">());
    if (!row.is_null<"read_interval">()) {
        if (const auto value = parseDouble(row.get<"read_interval">())) {
            item.set<"readInterval">(*value);
        }
    }
    if (!row.is_null<"storage_policy">()) {
        item.set<"storagePolicy">(row.get<"storage_policy">());
    }
    const auto capabilities = DeviceAccessService::capabilities(
        actor,
        DeviceAccessService::rank(row.get<"access_rank">()),
        row.get<"remote_control">()
    );
    item.set<"elementCount">(row.get<"element_count">());
    if (row.get<"protocol_type">() == "MQTT") {
        const auto points = mqttCardPointIds(row.get<"config">(), unreported, capabilities.canCommand);
        ruvia::model_array<ruvia::model_string> ids{};
        for (const auto& id : points) {
            ids.emplace_back(id);
        }
        item.set<"cardPointIds">(std::move(ids));
        item.set<"elementCount">(static_cast<std::int64_t>(points.size()));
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
        item.set<"edgeNodeId">(row.get<"edge_node_id">());
        item.set<"edgeNodeName">(row.get<"edge_node_name">());
        item.set<"edgeNodeImei">(row.get<"imei">());
    }
    if (!row.is_null<"edge_transport">()) {
        item.set<"edgeTransport">(row.get<"edge_transport">());
    }
    if (!row.is_null<"edge_interface">()) {
        item.set<"edgeInterface">(row.get<"edge_interface">());
    }
    if (!row.is_null<"edge_mode">()) {
        item.set<"edgeMode">(row.get<"edge_mode">());
    }
    if (!row.is_null<"edge_ip">()) {
        item.set<"edgeIp">(row.get<"edge_ip">());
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
        item.set<"serialParity">(row.get<"serial_parity">());
    }
}

struct LatestElement final {
    bool visible = true;
    std::string quality;
    std::int64_t sort = 0;
    std::int64_t observedAt = 0;
    double scale = 1.0;
    std::int64_t decimals = -1;
    std::string id;
    std::string name;
    std::string value{ "-" };
    std::string unit;
    std::string dataType;
    std::string group;
    std::string encode;
};

template <typename Item>
void applyRuntime(Item& item, const ruvia::redis_value& reply) {
    const auto reportTime = redisArrayField(reply, 1);
    if (!reportTime.empty()) {
        const auto milliseconds = toInt(reportTime);
        if (milliseconds > 0) {
            item.template set<"reportTime">(
                service::common::utcTimestampFromMilliseconds(milliseconds)
            );
        }
    }
    const bool connected = !redisArrayField(reply, 0).empty();
    item.template set<"connected">(connected);
    item.template set<"connectionState">(
        connected ? "connected" : "disconnected"
    );
    // 在线状态由遥测运行投影按设备在线窗口计算并在到期时推送，客户端不再自行推导。
    const auto state = redisArrayField(reply, 2);
    item.template set<"runtimeState">(state == "online" ? "online" : "offline");
    const auto reason = redisArrayField(reply, 3);
    if (!reason.empty()) {
        item.template set<"runtimeReason">(reason);
    }
}

template <typename Item>
void applyEdgeRuntime(
    Item& item,
    const ruvia::redis_value& sessionReply,
    const ruvia::redis_value& reply
) {
    const bool nodeOnline =
        sessionReply.kind() == ruvia::redis_value::kind_type::integer &&
        sessionReply.integer() > 0;
    const auto lastActivity = redisArrayField(reply, 3);
    if (!nodeOnline) {
        item.template set<"connected">(false);
        item.template set<"connectionState">("disconnected");
        EdgeStatusDto status{};
        status.set<"state">("offline");
        status.set<"reason">("边缘节点离线");
        if (!lastActivity.empty()) {
            const auto milliseconds = toInt(lastActivity);
            if (milliseconds > 0) {
                status.set<"lastActivityAt">(
                    service::common::utcTimestampFromMilliseconds(milliseconds)
                );
            }
        }
        item.template set<"edgeStatus">(std::move(status));
        return;
    }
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
void applyLatestElements(Item& item, const ruvia::redis_value& reply) {
    if (reply.kind() != ruvia::redis_value::kind_type::array) {
        return;
    }
    bool hasElementIds = false;
    std::set<std::string, std::less<>> elementIds;
    std::map<std::string, LatestElement, std::less<>> latest;

    const auto& entries = reply.array();
    for (std::size_t index = 0; index + 1 < entries.size(); index += 2) {
        if (!entries[index].is_string() ||
            !entries[index + 1].is_string()) {
            continue;
        }
        const auto field = entries[index].string();
        if (field == "_element_ids") {
            hasElementIds = true;
            const auto parsed = std::move(ruvia::json_value::parse(entries[index + 1].string())).value();
            if (parsed.is_object()) {
                (void)parsed.for_each_field(
                    [&](std::string_view key, const ruvia::json_value&) {
                        if (!key.empty()) {
                            elementIds.emplace(key);
                        }
                        return true;
                    }
                );
            }
            continue;
        }
        if (field.empty() || field.front() == '_') {
            continue;
        }
        const auto parsed = std::move(ruvia::json_value::parse(entries[index + 1].string())).value();
        if (!parsed.is_object()) {
            continue;
        }
        LatestElement element;
        element.id = jsonString(parsed, "id").value_or(std::string(field));
        element.name = jsonString(parsed, "name").value_or(element.id);
        element.dataType = jsonString(parsed, "dataType").value_or("");
        element.value = service::message::telemetry::canonicalPointText(
            jsonString(parsed, "value").value_or("-"),
            element.dataType
        );
        element.unit = jsonString(parsed, "unit").value_or("");
        if (const auto visible = parsed.get<bool>("visible").take_value()) {
            element.visible = static_cast<bool>(*visible);
        }
        element.quality = jsonString(parsed, "quality").value_or("missing");
        element.group = jsonString(parsed, "group").value_or("");
        element.encode = jsonString(parsed, "encode").value_or("");
        element.scale = jsonDouble(parsed, "scale", 1.0);
        element.decimals = jsonInt(parsed, "decimals", -1);
        element.sort = jsonInt(parsed, "sort", 0);
        element.observedAt = jsonInt(parsed, "observedAt", 0);
        const auto elementId = element.id;
        latest.insert_or_assign(elementId, std::move(element));
    }

    std::vector<LatestElement> elements;
    elements.reserve(latest.size());
    for (auto& [id, element] : latest) {
        if (hasElementIds && !elementIds.contains(id)) {
            continue;
        }
        elements.push_back(std::move(element));
    }
    std::sort(elements.begin(), elements.end(), [](const auto& left, const auto& right) {
        if (left.sort != right.sort) {
            return left.sort < right.sort;
        }
        return left.id < right.id;
    });
    ruvia::model_boxed_array<DeviceElementDto> dtos{};
    std::int64_t reportTime = 0;
    for (const auto& element : elements) {
        auto& dto = dtos.emplace_back();
        dto.set<"id">(element.id)
            .set<"name">(element.name)
            .set<"value">(element.value)
            .set<"unit">(element.unit)
            .set<"visible">(element.visible)
            .set<"quality">(element.quality)
            .set<"scale">(element.scale)
            .set<"decimals">(element.decimals);
        if (!element.dataType.empty()) {
            dto.set<"dataType">(element.dataType);
        }
        if (!element.group.empty()) {
            dto.set<"group">(element.group);
        }
        if (!element.encode.empty()) {
            dto.set<"encode">(element.encode);
        }
        reportTime = std::max(reportTime, element.observedAt);
    }
    item.template set<"elements">(std::move(dtos));
    if (reportTime > 0 && !item.template get<"reportTime">()) {
        item.template set<"reportTime">(
            service::common::utcTimestampFromMilliseconds(reportTime)
        );
    }
}

template <typename Item>
ruvia::task<void> fillLatest(service::middleware::RequestContext& c, const std::map<std::string, Item*, std::less<>>& items) {
    if (items.empty()) {
        co_return;
    }
    auto pipeline = redis(c).pipeline();
    const auto& scope = c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
    const auto presence = service::message::collector::presenceChannel(scope, {});
    const std::array<std::string_view, 2> args{ service::message::collector::kLinkOwnerPrefix, presence };

    struct ReplyBinding {
        Item* item;
        bool edgeTcp;
    };

    std::vector<ReplyBinding> bindings;
    bindings.reserve(items.size());
    for (const auto& [id, item] : items) {
        if (!item->template get<"deviceCode">()) {
            continue;
        }
        // 原子核验连接租约与链路归属；读取不会延长租约，也不读取历史连接身份。
        const auto runtime = service::message::telemetry::runtimeKey(id);
        const auto connection = service::message::collector::connectionKey(id);
        const std::array<std::string_view, 2> keys{ runtime, connection };
        pipeline.eval(entities::kDeviceConnectionStateScript, keys, args);
        pipeline.hget_all(service::message::telemetry::latestKey(id));
        const auto& node = item->template get<"edgeNodeId">();
        const auto& transport = item->template get<"edgeTransport">();
        const bool edgeTcp = node && transport && transport->view() == "tcp";
        if (edgeTcp) {
            pipeline.exists(service::message::edge::sessionKey(node->view()));
            pipeline.hmget(service::message::edge::deviceStatusKey(node->view(), item->template get<"id">()->view()), "state", "reason", "client_count", "last_activity_at_ms");
        }
        bindings.push_back({ item, edgeTcp });
    }
    // 每台设备有两或四个异构回复。按槽降级，不能因单个键出错丢弃整批。
    const auto replies = co_await std::move(pipeline).exec();
    std::size_t index = 0;
    for (const auto& [item, edgeTcp] : bindings) {
        applyRuntime(*item, replies[index++]);
        applyLatestElements(*item, replies[index++]);
        if (edgeTcp) {
            applyEdgeRuntime(*item, replies[index], replies[index + 1]);
            index += 2;
        }
    }
}

ruvia::task<DeviceItemDto> loadDetail(service::middleware::RequestContext& c, std::string_view id, MqttUnreportedPoints* unreported = nullptr) {
    const auto actor = co_await DeviceAccessService::actor(c, c.userId);
    auto queryBuilder = db(c).repository<entities::DeviceEntity>().query_builder("d");
    DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
    selectItemColumns(queryBuilder);
    queryBuilder.where((entities::DeviceEntity::column<"id">("d").to_expr() == sql::uuid(id)) && (ruvia::db_expr::table_column("d", kAccessRankColumn) > sql::integer(0)));
    const auto row = co_await queryBuilder.get_first<entities::DeviceDetails>();
    if (!row) {
        service::common::fail(18001, "设备不存在", 404);
    }
    DeviceItemDto item{};
    fillItem(item, *row, actor, unreported);
    DeviceItems itemById{ { std::string(id), &item } };
    if (auto io = co_await DeviceExternalIoService::load(db(c).repository<entities::ExternalIoSourceEntity>(), id)) {
        item.set<"externalIo">(std::move(*io));
    }
    co_await fillLatest(c, itemById);
    co_await deviceCommandPort(c).fillOperations(c, itemById, id);
    co_return item;
}

} // namespace

ruvia::task<DevicePageDataDto> DeviceQueryService::list(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds) {
    DevicePageDataDto result{};
    const auto ids = onlyIds ? service::common::changeUuids(*onlyIds) : std::vector<ruvia::uuid>{};
    if (onlyIds && ids.empty()) {
        result.set<"list">(ruvia::model_boxed_array<DeviceItemDto>{}).set<"total">(0);
        co_return result;
    }
    const auto actor = co_await DeviceAccessService::actor(c, c.userId);
    auto queryBuilder = db(c).repository<entities::DeviceEntity>().query_builder("d");
    DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
    selectItemColumns(queryBuilder);
    queryBuilder.where(ruvia::db_expr::table_column("d", kAccessRankColumn) > sql::integer(0)).order_by(entities::DeviceEntity::column<"group_id">("d").to_expr(), ruvia::order_direction::asc, ruvia::db_nulls_order::last).add_order_by(sortOrderExpression(entities::DeviceEntity::column<"protocol_params">("d").to_expr())).add_order_by(entities::DeviceEntity::column<"created_at">("d").asc()).add_order_by(entities::DeviceEntity::column<"id">("d").asc());
    if (onlyIds) {
        queryBuilder.and_where(entities::DeviceEntity::column<"id">("d").in(ids));
    }
    const auto rows = co_await queryBuilder.get_many<entities::DeviceDetails>();
    ruvia::model_boxed_array<DeviceItemDto> items{};
    std::map<std::string, DeviceItemDto*, std::less<>> itemsById;
    for (const auto& row : rows) {
        auto& item = items.emplace_back();
        fillItem(item, row, actor);
        itemsById.emplace(row.get<"id">(), &item);
    }
    co_await fillLatest(c, itemsById);
    result.set<"list">(std::move(items)).set<"total">(static_cast<std::int64_t>(rows.size()));
    co_return result;
}

ruvia::task<DeviceRealtimePageDto> DeviceQueryService::realtime(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds, RealtimeView view) {
    DeviceRealtimePageDto result{};
    const auto ids = onlyIds ? service::common::changeUuids(*onlyIds) : std::vector<ruvia::uuid>{};
    if (onlyIds && ids.empty()) {
        result.set<"list">(ruvia::model_boxed_array<DeviceRealtimeDto>{}).set<"total">(0);
        co_return result;
    }
    const auto actor = co_await DeviceAccessService::actor(c, c.userId);
    auto queryBuilder = db(c).repository<entities::DeviceEntity>().query_builder("d");
    DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
    const auto executionIsEdge = service::link::entities::LinkEntity::column<"execution">("l").to_expr() == "edge";

    using Link = service::link::entities::LinkEntity;
    const auto collectorModbus = (Link::column<"execution">("l").to_expr() == "collector") && (Link::column<"protocol">("l").to_expr() == "Modbus");
    const auto requiresRoute = view == RealtimeView::ModbusGateway ? ruvia::db_expr::coalesce({ collectorModbus, ruvia::db_expr::value(false) }) : ruvia::db_expr::value(false);
    queryBuilder.select({ { "id", sql::text(entities::DeviceEntity::column<"id">("d").to_expr()) }, { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(entities::DeviceEntity::column<"protocol_params">("d").to_expr(), "device_code"), ruvia::db_expr::value("") }) }, { "remote_control", DeviceAccessService::remoteControlEnabled(entities::DeviceEntity::column<"protocol_params">("d").to_expr()) }, { "access_rank", ruvia::db_expr::table_column("d", kAccessRankColumn) }, { "edge_node_id", ruvia::db_expr::case_when({ { executionIsEdge, sql::text(Link::column<"edge_node_id">("l").to_expr()) } }) }, { "edge_transport", ruvia::db_expr::case_when({ { executionIsEdge, ruvia::pg_expr::json_get_text(Link::column<"endpoint">("l").to_expr(), "transport") } }) }, { "requires_route", requiresRoute } }).from_cte("scoped_device").join<Link>(ruvia::db_join_type::left, "l", Link::column<"id">("l") == entities::DeviceEntity::column<"link_id">("d")).where(ruvia::db_expr::table_column("d", kAccessRankColumn) > sql::integer(0)).order_by(entities::DeviceEntity::column<"id">("d").asc());
    if (onlyIds) {
        queryBuilder.and_where(entities::DeviceEntity::column<"id">("d").in(ids));
    }
    if (view == RealtimeView::ModbusGateway) {
        const auto status = entities::DeviceEntity::column<"status">("d").to_expr();
        queryBuilder.and_where(status == ruvia::db_expr::value("enabled"));
    }
    const auto rows = co_await queryBuilder.get_many<entities::DeviceRealtime>();
    ruvia::model_boxed_array<DeviceRealtimeDto> items{};
    std::map<std::string, DeviceRealtimeDto*, std::less<>> itemsById;
    for (const auto& row : rows) {
        const auto capabilities = DeviceAccessService::capabilities(
            actor,
            DeviceAccessService::rank(row.get<"access_rank">()),
            row.get<"remote_control">()
        );
        auto& item = items.emplace_back();
        item.set<"id">(row.get<"id">())
            .set<"deviceCode">(row.get<"device_code">())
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
            item.set<"edgeNodeId">(row.get<"edge_node_id">());
        }
        if (!row.is_null<"edge_transport">()) {
            item.set<"edgeTransport">(row.get<"edge_transport">());
        }
        itemsById.emplace(row.get<"id">(), &item);
    }
    co_await fillLatest(c, itemsById);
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
    using Device = entities::DeviceEntity;
    using Group = entities::DeviceGroupEntity;
    const auto links = service::common::changeUuids(linkIds);
    const auto protocols = service::common::changeUuids(protocolConfigIds);
    const auto nodes = service::common::changeUuids(edgeNodeIds);
    const auto groups = service::common::changeUuids(groupIds);
    if (links.empty() && protocols.empty() && nodes.empty() && groups.empty()) {
        co_return std::vector<std::string>{};
    }
    auto queryBuilder = db(c).repository<Device>().query_builder("d");
    ruvia::db_predicate matches;
    if (!links.empty()) {
        matches.or_where(Device::column<"link_id">("d").in(links));
    }
    if (!protocols.empty()) {
        matches.or_where(Device::column<"protocol_config_id">("d").in(protocols));
    }
    if (!nodes.empty()) {
        matches.or_where(service::link::entities::LinkEntity::column<"edge_node_id">("l").in(nodes));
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
    queryBuilder.select({ { "id", sql::text(Device::column<"id">("d").to_expr()) } }).join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", service::link::entities::LinkEntity::column<"id">("l") == Device::column<"link_id">("d")).where(Device::column<"deleted_at">("d").is_null() && matches);
    co_return co_await queryBuilder.get_scalars<std::string>();
}

ruvia::task<DeviceItemDto> DeviceQueryService::detail(service::middleware::RequestContext& c, std::string_view id) {
    return loadDetail(c, id);
}

ruvia::task<ruvia::model_boxed_array<ModbusPoint>> DeviceQueryService::modbusPoints(service::middleware::RequestContext& c, std::string_view id) {
    MqttUnreportedPoints unreported;
    const auto device = co_await loadDetail(c, id, &unreported);
    // 两个索引仅在组装结果时借用 device 内的字段。
    const auto text = [](const std::optional<ruvia::model_string>& field) {
        return field ? field->view() : std::string_view{};
    };
    if (text(device.get<"status">()) != "enabled") {
        service::common::fail(18001, "设备不存在或未启用", 404);
    }
    using Operation = std::pair<std::string_view, std::string_view>;
    std::map<std::string_view, std::vector<Operation>> operationsByPoint;
    std::map<std::string_view, std::string_view> operationTypeByPoint;
    if (const auto& operations = device.get<"commandOperations">(); device.get<"canCommand">().value_or(false) && operations) {
        for (const auto& operation : *operations) {
            if (const auto& elements = operation.get<"elements">()) {
                for (const auto& element : *elements) {
                    if (const auto& elementId = element.get<"elementId">(); elementId && !elementId->view().empty()) {
                        const Operation item{ text(operation.get<"mqttMessageId">()), text(operation.get<"name">()) };
                        auto& entries = operationsByPoint[elementId->view()];
                        if (std::ranges::find(entries, item) == entries.end()) {
                            entries.push_back(item);
                        }
                        if (const auto dataType = text(element.get<"dataType">()); !dataType.empty()) {
                            operationTypeByPoint.try_emplace(elementId->view(), dataType);
                        }
                    }
                }
            }
        }
    }
    ruvia::model_boxed_array<ModbusPoint> result;
    if (const auto& elements = device.get<"elements">()) {
        for (const auto& element : *elements) {
            const auto pointId = text(element.get<"id">());
            if (pointId.empty() || !element.get<"visible">().value_or(false)) {
                continue;
            }
            const auto mqttPoint = unreported.find(pointId);
            const bool readable = mqttPoint == unreported.end() || mqttPoint->second.first;
            ruvia::model_boxed_array<ModbusPointOperation> operations;
            if (const auto found = operationsByPoint.find(pointId); found != operationsByPoint.end()) {
                for (const auto& [operationId, name] : found->second) {
                    const bool legacyAllowed = mqttPoint == unreported.end() || mqttPoint->second.second;
                    if (!operationId.empty() || legacyAllowed) {
                        operations.emplace_back().set<"id">(operationId).set<"name">(name);
                    }
                }
            }
            if (!readable && operations.empty()) {
                continue;
            }
            auto dataType = text(element.get<"dataType">());
            if (dataType.empty()) {
                if (const auto found = operationTypeByPoint.find(pointId); found != operationTypeByPoint.end()) {
                    dataType = found->second;
                }
            }
            result.emplace_back()
                .set<"id">(pointId)
                .set<"name">(text(element.get<"name">()))
                .set<"unit">(text(element.get<"unit">()))
                .set<"dataType">(dataType)
                .set<"readable">(readable)
                .set<"operations">(std::move(operations));
        }
    }
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<DeviceOptionDto>> DeviceQueryService::options(service::middleware::RequestContext& c) {
    const auto actor = co_await DeviceAccessService::actor(c, c.userId);
    auto queryBuilder = db(c).repository<entities::DeviceEntity>().query_builder("scoped_device");
    DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);

    queryBuilder.select({ { "id", sql::text(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">())) }, { "name", ruvia::db_expr::column(entities::DeviceEntity::column_name<"name">()) }, { "device_code", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(ruvia::db_expr::column(entities::DeviceEntity::column_name<"protocol_params">()), "device_code"), ruvia::db_expr::value("") }) }, { "remote_control", DeviceAccessService::remoteControlEnabled(ruvia::db_expr::column(entities::DeviceEntity::column_name<"protocol_params">())) }, { "access_rank", ruvia::db_expr::column(kAccessRankColumn) } }).from_cte("scoped_device").where((ruvia::db_expr::column(kAccessRankColumn) > sql::integer(0)) && (ruvia::db_expr::column(entities::DeviceEntity::column_name<"status">()) == ruvia::db_expr::value("enabled"))).order_by(ruvia::db_expr::column(entities::DeviceEntity::column_name<"name">()));
    const auto rows = co_await queryBuilder.get_many<entities::DeviceOption>();
    ruvia::model_boxed_array<DeviceOptionDto> result{};
    for (const auto& row : rows) {
        const auto capabilities = DeviceAccessService::capabilities(
            actor,
            DeviceAccessService::rank(row.get<"access_rank">()),
            row.get<"remote_control">()
        );
        auto& item = result.emplace_back();
        item.set<"id">(row.get<"id">())
            .set<"name">(row.get<"name">())
            .set<"deviceCode">(row.get<"device_code">())
            .set<"canEdit">(capabilities.canEdit)
            .set<"canDelete">(capabilities.canDelete)
            .set<"canShare">(capabilities.canShare)
            .set<"canCommand">(capabilities.canCommand)
            .set<"accessLevel">(capabilities.accessLevel);
    }
    co_return result;
}

} // namespace service::device
