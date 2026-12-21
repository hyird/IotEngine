#include "service/modules/device/device.service.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <exception>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/advisory_lock.h"
#include "service/common/device_parameter.h"
#include "service/common/feature_ports.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/protocol/protocol.service.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/system/auth/auth.entity.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/dept/dept.entity.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::device {

namespace {

constexpr std::string_view kSubjectTypeColumn = "subject_type";
constexpr std::string_view kSubjectIdColumn = "subject_id";
constexpr std::string_view kSubjectNameColumn = "subject_name";
constexpr std::string_view kInheritedColumn = "inherited";
constexpr std::string_view kJsonEachValueColumn = "value";
constexpr std::string_view kNilUuid = "00000000-0000-0000-0000-000000000000";

// Native MQTT points not bound to any report, with legacy-command eligibility.
using MqttUnreportedPoints = std::map<std::string, std::pair<bool, bool>, std::less<>>;

std::string str(const ruvia::model_string& value) {
    return std::string(value.view());
}

std::string str(const std::optional<ruvia::model_string>& value) {
    return value ? std::string(value->view()) : std::string{};
}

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

std::string packetJson(const std::optional<DevicePacketBody>& packet) {
    if (!packet) {
        return "";
    }
    std::string out = "{\"mode\":";
    out += service::utils::jsonQuoted(packet->get<"mode">() ? packet->get<"mode">()->view() : std::string_view("OFF"));
    if (packet->get<"content">()) {
        out += ",\"content\":";
        out += service::utils::jsonQuoted(packet->get<"content">()->view());
    }
    out.push_back('}');
    return out;
}

bool packetEnabled(const std::optional<DevicePacketBody>& packet) {
    return packet && packet->get<"mode">() && packet->get<"mode">()->view() != "OFF";
}

std::pair<ruvia::db_expr, ruvia::db_expr> registrationIdentityExpr(const ruvia::db_expr& registration) {
    const auto mode = ruvia::db_expr::call("upper", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(registration, "mode"), ruvia::db_expr::value("OFF") }) });
    const auto content = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(registration, "content"), ruvia::db_expr::value("") });
    const auto key = ruvia::db_expr::case_when(
        { { mode == "OFF", ruvia::db_expr::value("OFF:") },
          { mode == "HEX", sql::text("HEX:").concat(ruvia::db_expr::call("upper", { ruvia::db_expr::call("regexp_replace", { content, ruvia::db_expr::value("\\s"), ruvia::db_expr::value(""), ruvia::db_expr::value("g") }) })) } },
        sql::text("ASCII:").concat(content)
    );
    return { mode, key };
}

ruvia::task<void> requireEdgeDerivedFunctions(ruvia::db_transaction& transaction, std::string_view id) {
    if (const auto gap = co_await service::protocol::ProtocolService::deviceEdgeDerivedGap(transaction, id)) {
        service::common::fail(18002, gap->message, 400);
    }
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
    auto parameterConfig = std::move(ruvia::parse_json<service::common::DeviceParameterConfiguration>(row.get<"config">())).value();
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

ruvia::task<entities::DeviceConnection> currentConnection(service::middleware::RequestContext& c, std::string_view id) {
    using Device = entities::DeviceEntity;
    using Link = service::link::entities::LinkEntity;
    auto query = db(c).repository<Device>().query_builder("d");
    query.select({ { "link_id", sql::text(Device::column<"link_id">("d").to_expr()) }, Link::column<"edge_node_id">("l").coalesce_text(), { "protocol_config_id", sql::text(Device::column<"protocol_config_id">("d").to_expr()) }, Link::column<"execution">("l").select() })
        .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .where(Device::column<"id">("d") == id && Device::column<"deleted_at">("d").is_null());
    auto current = co_await query.get_first<entities::DeviceConnection>();
    if (!current) {
        service::common::fail(18001, "设备不存在", 404);
    }
    co_return std::move(*current);
}

ruvia::db_query_builder<service::link::entities::LinkEntity> linkProtocolQuery(ruvia::db_transaction& transaction, std::string_view linkId, std::string_view configId) {
    using Link = service::link::entities::LinkEntity;
    using Model = service::protocol::entities::ProtocolConfigEntity;
    auto query = transaction.repository<Link>().query_builder("l");
    query.join_using<Model>(ruvia::db_join_type::inner, "p", { Link::column_name<"protocol">() })
        .where(Link::column<"id">("l") == linkId && Model::column<"id">("p") == configId && Link::column<"deleted_at">("l").is_null() && Model::column<"deleted_at">("p").is_null());
    return query;
}

ruvia::task<void> lockConnectionNodes(ruvia::db_transaction& transaction, std::string_view prior, std::string_view next) {
    std::set<std::string> nodes;
    if (!prior.empty()) {
        nodes.emplace(prior);
    }
    if (!next.empty()) {
        nodes.emplace(next);
    }
    for (const auto& id : nodes) {
        if (!ruvia::uuid::try_parse(id)) {
            service::common::fail(18002, "边缘节点 ID 无效", 400);
        }
        auto queryBuilder = transaction.repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
        queryBuilder.select({ service::edge_node::entities::EdgeNodeEntity::column<"id">().select() }).where(service::edge_node::entities::EdgeNodeEntity::column<"id">() == id).lock({ .mode_ = ruvia::db_row_lock::update });
        (void)co_await queryBuilder.get_scalar<std::string>();
    }
}

template <typename Database>
ruvia::task<std::optional<DeviceExternalIoBody>> loadExternalIo(Database&& database, std::string_view id) {
    using Source = entities::ExternalIoSourceEntity;
    auto builder = database.template repository<Source>().query_builder();
    builder.select({ { "protocol_config_id", sql::text(Source::column<"protocol_config_id">().to_expr()) }, Source::column<"derived_config">().select() })
        .where(Source::column<"device_id">() == id);
    const auto source = co_await builder.get_first();
    if (!source) {
        co_return std::nullopt;
    }
    DeviceExternalIoBody result{};
    result.set<"protocolConfigId">(source->template get<"protocol_config_id">());
    auto derived = std::move(ruvia::parse_json<service::protocol::DerivedPointsConfig>(source->template get<"derived_config">())).value();
    if (derived.template get<"derivedPoints">()) {
        result.set<"derivedPoints">(*std::move(derived).template take<"derivedPoints">());
    }
    co_return result;
}

template <typename Body>
void validateStandaloneIo(const Body& body, std::string_view modelId) {
    if (body.template is_present<"externalIo">() &&
        (!body.template get<"externalIo">() || body.template get<"externalIo">()->template get<"protocolConfigId">().view() != modelId ||
         (body.template get<"externalIo">()->template get<"derivedPoints">() && !body.template get<"externalIo">()->template get<"derivedPoints">()->empty()))) {
        service::common::fail(18002, "独立外部 IO 只使用所选 IO 方案", 400);
    }
}

ruvia::task<void> clearExternalIo(ruvia::db_transaction& transaction, std::string_view id) {
    using Source = entities::ExternalIoSourceEntity;
    auto builder = transaction.repository<Source>().delete_builder();
    builder.where(Source::column<"device_id">() == id);
    (void)co_await builder.execute();
}

ruvia::task<void> saveExternalIo(ruvia::db_transaction& transaction, std::string_view id, std::string_view linkId, std::string_view primaryModelId, const DeviceExternalIoBody& input) {
    using Link = service::link::entities::LinkEntity;
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using Model = service::protocol::entities::ProtocolConfigEntity;
    using Source = entities::ExternalIoSourceEntity;
    auto builder = transaction.repository<Link>().query_builder("l");
    builder.select({ { "node", sql::text(Link::column<"edge_node_id">("l").to_expr()) }, Node::column<"capability">("n").select(), Node::column<"model">("n").select() })
        .join<Node>(ruvia::db_join_type::inner, "n", Node::column<"id">("n") == Link::column<"edge_node_id">("l"))
        .where((Link::column<"id">("l").to_expr() == sql::uuid(linkId)) && (Link::column<"execution">("l") == "edge") && (Node::column<"enrollment_status">("n") == "approved"))
        .lock({ .mode_ = ruvia::db_row_lock::update });
    const auto node = co_await builder.get_first<entities::ExternalIoNode>();
    if (!node) {
        service::common::fail(18002, "外部 IO 必须与设备采集链路属于同一边缘节点", 400);
    }
    const auto& nodeId = node->get<"node">();
    const auto capability = std::move(ruvia::json_value::parse(node->get<"capability">())).value();
    const auto ioCapability = capability.get<ruvia::json_value>("externalIo").take_value();
    if (!ioCapability || !static_cast<bool>(ioCapability->get<bool>("supported").take_value().value_or(false))) {
        service::common::fail(18002, "该边缘节点固件未声明外部 IO 能力，请先升级固件", 400);
    }
    auto modelsBuilder = transaction.repository<Model>().query_builder();
    const std::string ioModelId(input.get<"protocolConfigId">().view());
    modelsBuilder.select({ { "id", sql::text(Model::column<"id">().to_expr()) }, Model::column<"protocol">().select(), Model::column<"config">().select() })
        .where(((Model::column<"id">() == primaryModelId) || (Model::column<"id">() == std::string_view(ioModelId))) && Model::column<"deleted_at">().is_null() && (Model::column<"enabled">() == true))
        .lock({ .mode_ = ruvia::db_row_lock::update });
    const auto models = co_await modelsBuilder.get_many();
    std::string_view primaryConfig = primaryModelId == ioModelId ? "{}" : "", ioConfig;
    for (const auto& row : models) {
        if (row.get<"id">() == ioModelId && row.get<"protocol">() == "ExternalIO") {
            ioConfig = row.get<"config">();
        } else if (row.get<"id">() == primaryModelId) {
            primaryConfig = row.get<"config">();
        }
    }
    if (primaryConfig.empty() || ioConfig.empty()) {
        service::common::fail(18002, "采集协议或外部 IO 配置不存在或未启用", 400);
    }
    if (primaryModelId == ioModelId) {
        const auto protocols = capability.get<ruvia::model_array<ruvia::model_string>>("protocols").take_value();
        if (!protocols || std::ranges::none_of(*protocols, [](const auto& protocol) {
                return protocol.view() == "ExternalIO";
            })) {
            service::common::fail(18002, "节点固件不支持独立外部 IO，请先升级固件", 400);
        }
    }
    const auto io = std::move(ruvia::parse_json<service::protocol::ExternalIoConfig>(ioConfig)).value();
    service::protocol::ProtocolService::validateExternalIoCapability(io, node->get<"model">(), capability);
    co_await service::protocol::ProtocolService::requireExternalIoOutputs(transaction, nodeId, id, ioModelId, io);
    service::protocol::DerivedPointsConfig derived{};
    if (input.get<"derivedPoints">()) {
        derived.set<"derivedPoints">(*input.get<"derivedPoints">());
    }
    const auto derivedValue = ruvia::json_value(derived);
    const std::array sources{ std::move(ruvia::json_value::parse(primaryConfig)).value(), std::move(ruvia::json_value::parse(ioConfig)).value() };
    (void)service::protocol::ProtocolService::validateDerivedPoints(derivedValue, sources);
    Source source;
    source.set<"device_id">(id).set<"link_id">(linkId).set<"node_id">(nodeId).set<"protocol_config_id">(ioModelId).set<"derived_config">(derivedValue.view());
    (void)co_await transaction.repository<Source>().insert(source);
}

// 扁平字段（必填/长度/枚举/范围/UUID/timezone）由声明式校验器保证；
// 此处只做跨字段、依赖 DB 与协议相关的校验（保留 18002/18003 域码）。
template <typename Body>
ruvia::task<void> validate(ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const Body& body, bool required, std::string_view currentConfigId = {}) {
    if (const auto& parameters = body.template get<"parameters">(); parameters) {
        if (parameters->view().size() > 262144) {
            service::common::fail(18002, "固有属性最多 256 KiB", 400);
        }
        std::set<std::string, std::less<>> names;
        const bool valid = parameters->for_each_field([&](std::string_view name, const ruvia::json_value&) {
            return service::common::isValidDeviceParameterName(name) && names.emplace(name).second && names.size() <= 256;
        });
        if (!valid) {
            service::common::fail(18002, "固有属性名须为 1–100 字节且不能重复，最多 256 项", 400);
        }
    }
    service::device::validatePacket(body.template get<"heartbeat">());
    service::device::validatePacket(body.template get<"registration">());
    const auto linkId = std::string(resolvedLinkId);
    const auto requestedConfigId = str(body.template get<"protocolConfigId">());
    const auto configId = requestedConfigId.empty() ? std::string(currentConfigId) : requestedConfigId;
    if (required && linkId.empty()) {
        service::common::fail(18003, "请选择通道", 400);
    }
    if (required && configId.empty()) {
        service::common::fail(18003, "请选择设备类型", 400);
    }

    const ruvia::model_string* code = [&]() -> const ruvia::model_string* {
        if constexpr (std::is_same_v<Body, CreateDeviceBody>) {
            return &body.template get<"deviceCode">();
        } else {
            const auto& value = body.template get<"deviceCode">();
            return value ? &*value : nullptr;
        }
    }();
    if (code) {
        if (code->view().empty() || code->view().size() > 100) {
            service::common::fail(18002, "设备编码长度必须在 1 - 100 之间", 400);
        }
        for (const auto character : code->view()) {
            if (!std::isalnum(static_cast<unsigned char>(character)) && character != '-' && character != '_') {
                service::common::fail(18002, "设备编码只能包含字母、数字、连字符和下划线", 400);
            }
        }
    }
    if (body.template get<"groupId">() && !body.template get<"groupId">()->view().empty()) {
        auto groupQueryBuilder = transaction.repository<entities::DeviceGroupEntity>().query_builder();
        groupQueryBuilder.select({ { "value0", sql::integer(1) } }).where((ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(body.template get<"groupId">()->view())) && ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
        if (!co_await groupQueryBuilder.get_exists()) {
            service::common::fail(18003, "设备分组不存在", 400);
        }
    }
    if (configId.empty() || linkId.empty()) {
        co_return;
    }

    using Model = service::protocol::entities::ProtocolConfigEntity;
    auto relationQueryBuilder = linkProtocolQuery(transaction, linkId, configId);
    relationQueryBuilder.select({ Model::column<"protocol">("p").select(), Model::column<"config">("p").select() });
    const auto relation = co_await relationQueryBuilder.template get_first<Model>();
    if (!relation) {
        service::common::fail(18003, "通道或设备类型不存在，或协议不一致", 400);
    }
    const std::string& configProtocol = relation->template get<"protocol">();
    if (const auto& values = body.template get<"parameters">(); values && configProtocol != "MQTT") {
        const service::common::DeviceParameterConfiguration definition = std::move(ruvia::parse_json<service::common::DeviceParameterConfiguration>(relation->template get<"config">())).value();

        if (const auto& fields = definition.get<"parameters">(); fields) {
            for (const auto& field : *fields) {
                const auto name = field.get<"name">().view();
                const auto value = values->template get<ruvia::json_value>(name).take_value();
                if (value && !service::common::deviceParameterValueMatches(field.get<"dataType">().view(), *value)) {
                    service::common::fail(18002, "固有属性类型不匹配: " + std::string(name), 400);
                }
            }
        }
    }
    if (configProtocol == "MQTT" && (required || body.template get<"parameters">())) {
        try {
            if (!body.template get<"parameters">()) {
                throw std::invalid_argument("请填写设备标识固有属性");
            }
            const auto values = std::move(ruvia::json_value::parse(body.template get<"parameters">()->view())).value();
            const auto config = std::move(ruvia::json_value::parse(relation->template get<"config">())).value();
            service::protocol::ProtocolService::validateMqttDeviceValues(config, values);
        } catch (const std::invalid_argument& error) {
            service::common::fail(18002, error.what(), 400);
        }
    }
    if (configProtocol == "SL651" &&
        (packetEnabled(body.template get<"heartbeat">()) || packetEnabled(body.template get<"registration">()))) {
        service::common::fail(18002, "SL651 设备不支持配置注册包或心跳包", 400);
    }
    if (configProtocol == "DLT645" && code) {
        if (code->view().size() != 12 || !std::all_of(code->view().begin(), code->view().end(), [](unsigned char c) {
                return std::isdigit(c) != 0;
            })) {
            service::common::fail(18002, "DL/T645 表地址必须是 12 位数字，不足时左侧补零", 400);
        }
    }
    if (configProtocol == "SL651" && code) {
        if (code->view().size() != 10) {
            service::common::fail(18002, "SL651 遥测站地址必须是 10 位数字，不足时左侧补零", 400);
        }
        for (const auto character : code->view()) {
            if (!std::isdigit(static_cast<unsigned char>(character))) {
                service::common::fail(18002, "SL651 设备编码必须是数字遥测站地址", 400);
            }
        }
    }
}

template <typename Body>
ruvia::task<void> validateRuntimeIdentity(ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const Body& body, std::optional<std::string> excludedId) {
    const std::string excluded = excludedId.value_or(std::string(kNilUuid));
    const std::string inLinkId = std::string(resolvedLinkId);
    const std::string inTargetId = str(body.template get<"targetId">());
    const std::string inConfigId = str(body.template get<"protocolConfigId">());
    const std::string inSlaveId =
        body.template get<"slaveId">() ? std::to_string(static_cast<std::int64_t>(*body.template get<"slaveId">())) : "";
    const std::string inRegistration = packetJson(body.template get<"registration">());
    const std::string inHeartbeat = packetJson(body.template get<"heartbeat">());
    ruvia::db_query currentDevice;
    currentDevice.select({ ruvia::db_expr::column(entities::DeviceEntity::column_name<"link_id">()), ruvia::db_expr::column(entities::DeviceEntity::column_name<"protocol_config_id">()), ruvia::db_expr::column(entities::DeviceEntity::column_name<"protocol_params">()) })
        .from(entities::DeviceEntity::table_name())
        .where((ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(excluded)) && ruvia::db_expr::column(entities::DeviceEntity::column_name<"deleted_at">()).is_null());
    const auto currentParams = entities::DeviceEntity::column<"protocol_params">("current").to_expr();
    const auto candidateLink = ruvia::db_expr::coalesce({ sql::nullableUuid(inLinkId), entities::DeviceEntity::column<"link_id">("current").to_expr() });
    const auto candidateTarget = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inTargetId)), ruvia::db_expr::value("")), ruvia::pg_expr::json_get_text(currentParams, "target_id"), ruvia::db_expr::value("") });
    const auto candidateConfig = ruvia::db_expr::coalesce({ sql::nullableUuid(inConfigId), entities::DeviceEntity::column<"protocol_config_id">("current").to_expr() });
    const auto inputSlave = ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inSlaveId)), ruvia::db_expr::value(""));
    const auto storedSlave = ruvia::pg_expr::json_get_text(currentParams, "slave_id");
    const auto parseSlave = [&](const ruvia::db_expr& value) {
        return ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), ruvia::db_expr(value).cast(ruvia::db_data_type::integer) } });
    };
    const auto candidateSlave = ruvia::db_expr::coalesce({ parseSlave(inputSlave), parseSlave(storedSlave), sql::integer(1) });
    const auto defaultPacket = ruvia::db_expr::value(R"({"mode":"OFF"})").cast(ruvia::db_data_type::jsonb);
    const auto candidateRegistration = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inRegistration)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::jsonb), ruvia::pg_expr::json_get(currentParams, "registration"), defaultPacket });
    const auto candidateHeartbeat = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inHeartbeat)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::jsonb), ruvia::pg_expr::json_get(currentParams, "heartbeat"), defaultPacket });
    const auto [registrationModeExpr, registrationKeyExpr] = registrationIdentityExpr(candidateRegistration);
    const auto heartbeatModeExpr = ruvia::db_expr::call("upper", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(candidateHeartbeat, "mode"), ruvia::db_expr::value("OFF") }) });
    auto candidateBuilder = transaction.repository<service::link::entities::LinkEntity>().query_builder("link");
    candidateBuilder.with("current_device", currentDevice);
    ruvia::pg_query_builder(candidateBuilder).from_function(ruvia::db_expr::call("generate_series", { sql::integer(1), sql::integer(1) }), "base");
    candidateBuilder
        .select({ { "link_id", sql::text(candidateLink) }, { "mode", ruvia::pg_expr::json_get_text(service::link::entities::LinkEntity::column<"endpoint">("link").to_expr(), "mode") }, service::protocol::entities::ProtocolConfigEntity::column<"protocol">("protocol").select(), { "target", candidateTarget }, { "slave", candidateSlave }, { "registration_mode", registrationModeExpr }, { "registration_key", registrationKeyExpr }, { "heartbeat_mode", heartbeatModeExpr } })
        .join_cte(ruvia::db_join_type::left, "current_device", "current", sql::boolean(true).is_true())
        .template join<service::link::entities::LinkEntity>(ruvia::db_join_type::inner, "link", (service::link::entities::LinkEntity::column<"id">("link").to_expr() == candidateLink) && service::link::entities::LinkEntity::column<"deleted_at">("link").is_null())
        .template join<service::protocol::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "protocol", (service::protocol::entities::ProtocolConfigEntity::column<"id">("protocol").to_expr() == candidateConfig) && service::protocol::entities::ProtocolConfigEntity::column<"deleted_at">("protocol").is_null());
    const std::optional<entities::DeviceRuntimeIdentity> candidate = co_await candidateBuilder.template get_first<entities::DeviceRuntimeIdentity>();
    if (!candidate) {
        co_return;
    }

    const auto& linkId = candidate->get<"link_id">();
    const auto linkMode = candidate->is_null<"mode">() ? std::string_view{} : std::string_view(candidate->get<"mode">());
    const auto& protocol = candidate->get<"protocol">();
    const auto& targetId = candidate->get<"target">();
    const auto slaveId = candidate->get<"slave">();
    const auto& registrationMode = candidate->get<"registration_mode">();
    const auto& registrationKey = candidate->get<"registration_key">();
    const auto& heartbeatMode = candidate->get<"heartbeat_mode">();
    if (linkMode != "TCP Server" || protocol == "SL651") {
        if (registrationMode != "OFF" || heartbeatMode != "OFF") {
            service::common::fail(18002, protocol == "SL651" ? "SL651 设备不支持配置注册包或心跳包" : "仅 TCP Server 设备支持配置注册包或心跳包", 400);
        }
    }
    if (protocol != "Modbus" && protocol != "S7" && protocol != "MC" && protocol != "FINS") {
        co_return;
    }

    const auto siblingParams = entities::DeviceEntity::column<"protocol_params">("device").to_expr();
    const auto siblingSlaveText = ruvia::pg_expr::json_get_text(siblingParams, "slave_id");
    const auto siblingSlave = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ siblingSlaveText, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), ruvia::db_expr(siblingSlaveText).cast(ruvia::db_data_type::integer) } }), sql::integer(1) });
    const auto [siblingMode, siblingKey] = registrationIdentityExpr(ruvia::pg_expr::json_get(siblingParams, "registration"));
    auto siblingsQueryBuilder = transaction.repository<entities::DeviceEntity>().query_builder("device");
    siblingsQueryBuilder.select({ entities::DeviceEntity::column<"name">("device").select(), { "slave", siblingSlave }, { "target", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(siblingParams, "target_id"), ruvia::db_expr::value("") }) }, { "registration_mode", siblingMode }, { "registration_key", siblingKey } }).template join<service::protocol::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "config", (service::protocol::entities::ProtocolConfigEntity::column<"id">("config") == entities::DeviceEntity::column<"protocol_config_id">("device")) && service::protocol::entities::ProtocolConfigEntity::column<"deleted_at">("config").is_null()).where((entities::DeviceEntity::column<"link_id">("device").to_expr() == sql::uuid(linkId)) && (entities::DeviceEntity::column<"id">("device").to_expr() != sql::uuid(excluded)) && entities::DeviceEntity::column<"deleted_at">("device").is_null() && (service::protocol::entities::ProtocolConfigEntity::column<"protocol">("config").to_expr() == ruvia::db_expr::value(protocol))).order_by(entities::DeviceEntity::column<"id">("device").asc());
    const ruvia::entity_rows<entities::DeviceRuntimeIdentity> siblings = co_await siblingsQueryBuilder.template get_many<entities::DeviceRuntimeIdentity>();

    if (linkMode == "TCP Client") {
        if (targetId.empty()) {
            co_return;
        }
        for (const auto& sibling : siblings) {
            if (sibling.get<"target">() != targetId) {
                continue;
            }
            const auto& name = sibling.get<"name">();
            if (protocol == "S7" || protocol == "MC" || protocol == "FINS") {
                service::common::fail(
                    18006,
                    protocol + " 同一目标地址只能关联一个设备，冲突设备: " + name,
                    409
                );
            }
            if (sibling.get<"slave">() == slaveId) {
                service::common::fail(
                    18006,
                    "Modbus 同一目标地址下 Slave ID 重复，冲突设备: " + name,
                    409
                );
            }
        }
        co_return;
    }
    if (linkMode != "TCP Server") {
        co_return;
    }

    if (protocol == "Modbus" && !siblings.empty()) {
        if (registrationMode == "OFF") {
            service::common::fail(18006, "Modbus TCP Server 链路存在多个设备时必须配置注册包", 409);
        }
        for (const auto& sibling : siblings) {
            const auto& name = sibling.get<"name">();
            if (sibling.get<"registration_mode">() == "OFF") {
                service::common::fail(
                    18006,
                    "Modbus TCP Server 链路存在未配置注册包的设备: " + name,
                    409
                );
            }
            if (sibling.get<"registration_key">() == registrationKey && sibling.get<"slave">() == slaveId) {
                service::common::fail(
                    18006,
                    "Modbus 同一链路和注册码下 Slave ID 重复，冲突设备: " + name,
                    409
                );
            }
        }
        co_return;
    }

    if (protocol == "S7" || protocol == "MC" || protocol == "FINS") {
        for (const auto& sibling : siblings) {
            if (sibling.get<"registration_key">() == registrationKey) {
                service::common::fail(18006, protocol + " TCP Server 同一链路下注册码重复，冲突设备: " + sibling.get<"name">(), 409);
            }
        }
    }
}

template <typename Body>
ruvia::task<void> ensureUnique(ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const Body& body, std::optional<std::string> excludedId) {
    const auto& name = body.template get<"name">();
    const auto& code = body.template get<"deviceCode">();
    if constexpr (std::is_same_v<Body, UpdateDeviceBody>) {
        if (!name && !code) {
            co_return;
        }
    }
    const std::string nameValue = str(name);
    const std::string codeValue = str(code);
    const std::string_view excluded = excludedId ? std::string_view(*excludedId) : kNilUuid;
    ruvia::db_query currentLink;
    currentLink.select(ruvia::db_expr::column(entities::DeviceEntity::column_name<"link_id">()))
        .from(entities::DeviceEntity::table_name())
        .where(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(excluded))
        .limit(1);
    const auto nameMatch = (sql::text(nameValue) != sql::text("")) && (ruvia::db_expr::column(entities::DeviceEntity::column_name<"name">()) == ruvia::db_expr::value(nameValue));
    const auto codeMatch = (sql::text(codeValue) != sql::text("")) && ruvia::pg_column<entities::DeviceEntity, "protocol_params">().json_text_equals("device_code", codeValue) && (entities::DeviceEntity::column<"link_id">().to_expr() == ruvia::db_expr::coalesce({ sql::nullableUuid(resolvedLinkId), ruvia::db_expr::subquery(currentLink) }));
    auto queryBuilder = transaction.repository<entities::DeviceEntity>().query_builder();
    queryBuilder.where(entities::DeviceEntity::column<"deleted_at">().is_null() && entities::DeviceEntity::column<"id">() != excluded && (nameMatch || codeMatch));
    if (co_await queryBuilder.get_exists()) {
        service::common::fail(18004, "设备名称已存在或同一链路的设备编码重复", 409);
    }
}

template <typename Body>
ruvia::task<void> validateParent(service::middleware::RequestContext& c, const Body& body, std::optional<std::string> currentId) {
    using Group = entities::DeviceGroupEntity;
    const auto& parent = body.template get<"parentId">();
    if (!parent || parent->view().empty()) {
        co_return;
    }
    if (!ruvia::uuid::try_parse(parent->view())) {
        service::common::fail(18008, "上级分组必须是 UUID", 400);
    }
    if (currentId && parent->view() == *currentId) {
        service::common::fail(18009, "上级分组不能是自身", 409);
    }
    if (!currentId) {
        auto queryBuilder = db(c).repository<Group>().query_builder();
        queryBuilder.where(sql::activeId<Group>(parent->view()));
        if (!co_await queryBuilder.get_exists()) {
            service::common::fail(18008, "上级分组不存在", 400);
        }
        co_return;
    }
    ruvia::db_query ancestorBase;
    ancestorBase
        .select(Group::column<"id">("g").to_expr())
        .select(Group::column<"parent_id">("g").to_expr())
        .from(Group::table_name(), "g")
        .where((Group::column<"id">("g").to_expr() == sql::uuid(parent->view())) && Group::column<"deleted_at">("g").is_null());
    ruvia::db_query ancestorStep;
    ancestorStep
        .select(Group::column<"id">("p").to_expr())
        .select(Group::column<"parent_id">("p").to_expr())
        .from(Group::table_name(), "p")
        .join(ruvia::db_join_type::inner, "group_ancestors", "a", Group::column<"id">("p") == Group::column<"parent_id">("a"))
        .where(Group::column<"deleted_at">("p").is_null());
    ancestorBase.combine(ruvia::db_set_operation::union_, ancestorStep);

    const std::array<ruvia::borrowed_text, 2> ancestorColumns{ { "id", "parent_id" } };
    auto queryBuilder = db(c).repository<Group>().query_builder("a");
    queryBuilder.with("group_ancestors", ancestorBase, { .recursive_ = true, .columns_ = ancestorColumns })
        .select({ { "id", ruvia::db_expr::table_column("a", "id").cast(ruvia::db_data_type::text) } })
        .from_cte("group_ancestors");
    const auto ancestors = co_await queryBuilder.get_scalars<std::string>();
    if (ancestors.empty()) {
        service::common::fail(18008, "上级分组不存在", 400);
    }
    if (std::ranges::find(ancestors, *currentId) != ancestors.end()) {
        service::common::fail(18009, "上级分组不能是自身或其下级分组", 409);
    }
}

ruvia::task<void> requireGroupManageOwner(service::middleware::RequestContext& c, std::string_view ownerId) {
    if (c.userId == ownerId) {
        co_return;
    }
    if (!co_await service::auth::AuthService::isSuperAdmin(c, c.userId)) {
        service::common::fail(18015, "只能管理自己创建的设备分组", 403);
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
    if (auto io = co_await loadExternalIo(db(c), id)) {
        item.set<"externalIo">(std::move(*io));
    }
    co_await fillLatest(c, itemById);
    co_await deviceCommandPort(c).fillOperations(c, itemById, id);
    co_return item;
}

ruvia::db_expr shareLevelExpr(std::string_view alias) {
    const auto actions = ruvia::pg_column<service::auth::entities::ResourceGrantEntity, "actions">(alias);
    return ruvia::db_expr::case_when({ { actions.json_has_any_key({ "control", "write" }), sql::text("operate") } }, sql::text("view"));
}

ruvia::model_boxed_array<DeviceShareItemDto> shareItems(const ruvia::entity_rows<entities::DeviceShare>& rows) {
    ruvia::model_boxed_array<DeviceShareItemDto> result{};
    for (const auto& row : rows) {
        result.emplace_back().set<"id">(row.get<"id">()).set<"subjectType">(row.get<"subject_type">()).set<"subjectId">(row.get<"subject_id">()).set<"subjectName">(row.get<"subject_name">()).set<"accessLevel">(row.get<"access_level">()).set<"sourceType">(row.get<"source_type">()).set<"sourceGroupId">(row.get<"source_group_id">()).set<"sourceGroupName">(row.get<"source_group_name">()).set<"inherited">(row.get<"inherited">()).set<"createdAt">(row.get<"created_at">()).set<"updatedAt">(row.get<"updated_at">());
    }
    return result;
}

ruvia::task<ruvia::model_boxed_array<DeviceShareTargetDto>> loadShareTargets(service::middleware::RequestContext& c, const ruvia::db_query& owner) {
    ruvia::db_query users;
    users.select({ sql::text("user"), sql::text(service::user::entities::UserEntity::column<"id">("target").to_expr()), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(service::user::entities::UserEntity::column<"nickname">("target").to_expr(), ruvia::db_expr::value("")), service::user::entities::UserEntity::column<"username">("target").to_expr() }) })
        .from(service::user::entities::UserEntity::table_name(), "target")
        .where((service::user::entities::UserEntity::column<"status">("target") == "enabled") && service::user::entities::UserEntity::column<"deleted_at">("target").is_null() && (service::user::entities::UserEntity::column<"id">("target").to_expr() != ruvia::db_expr::subquery(owner)));
    ruvia::db_query departments;
    departments.select({ sql::text("department"), sql::text(service::dept::entities::DeptEntity::column<"id">("department").to_expr()), service::dept::entities::DeptEntity::column<"name">("department").to_expr() })
        .from(service::dept::entities::DeptEntity::table_name(), "department")
        .where((service::dept::entities::DeptEntity::column<"status">("department") == "enabled") && service::dept::entities::DeptEntity::column<"deleted_at">("department").is_null());
    users.combine(ruvia::db_set_operation::union_all, departments);
    const std::array<ruvia::borrowed_text, 3> sourceColumns{ { "subject_type", "subject_id", "subject_name" } };
    auto queryBuilder = db(c).repository<service::user::entities::UserEntity>().query_builder("share_target");
    queryBuilder.with("share_target", users, { .columns_ = sourceColumns })
        .select({ { "subject_type", ruvia::db_expr::table_column("share_target", "subject_type") }, { "subject_id", ruvia::db_expr::table_column("share_target", "subject_id") }, { "subject_name", ruvia::db_expr::table_column("share_target", "subject_name") } })
        .from_cte("share_target")
        .order_by(ruvia::db_expr::table_column("share_target", kSubjectTypeColumn))
        .add_order_by(ruvia::db_expr::table_column("share_target", kSubjectNameColumn))
        .add_order_by(ruvia::db_expr::table_column("share_target", kSubjectIdColumn));
    const auto rows = co_await queryBuilder.get_many<entities::DeviceShareTarget>();
    ruvia::model_boxed_array<DeviceShareTargetDto> result{};
    for (const auto& row : rows) {
        result.emplace_back().set<"subjectType">(row.get<"subject_type">()).set<"subjectId">(row.get<"subject_id">()).set<"subjectName">(row.get<"subject_name">());
    }
    co_return result;
}

struct NormalizedShare final {
    std::string subjectType;
    std::string subjectId;
    std::string accessLevel;
};

std::vector<NormalizedShare> normalizeShares(const ReplaceDeviceSharesBody& body) {
    std::vector<NormalizedShare> shares;
    shares.reserve(body.get<"shares">().size());
    std::set<std::string, std::less<>> uniqueSubjects;
    for (const auto& item : body.get<"shares">()) {
        if (!item.get<"subjectType">() || !item.get<"subjectId">() || !item.get<"accessLevel">()) {
            service::common::fail(18010, "分享对象参数不完整", 400);
        }
        NormalizedShare share{ std::string(item.get<"subjectType">()->view()),
                               std::string(item.get<"subjectId">()->view()),
                               std::string(item.get<"accessLevel">()->view()) };
        if (share.subjectType != "user" && share.subjectType != "department") {
            service::common::fail(18010, "分享对象类型无效", 400);
        }
        if (!ruvia::uuid::try_parse(share.subjectId)) {
            service::common::fail(18010, "分享对象 ID 必须是 UUID", 400);
        }
        if (share.accessLevel != "view" && share.accessLevel != "operate") {
            service::common::fail(18010, "设备访问级别无效", 400);
        }
        if (!uniqueSubjects.emplace(share.subjectType + ":" + share.subjectId).second) {
            service::common::fail(18010, "分享对象不能重复", 400);
        }
        shares.emplace_back(std::move(share));
    }
    return shares;
}

ruvia::task<void> validateShareTargets(ruvia::db_transaction& transaction, const std::vector<NormalizedShare>& shares, std::string_view ownerId) {
    for (const auto& share : shares) {
        if (share.subjectType == "user") {
            if (share.subjectId == ownerId) {
                service::common::fail(18010, "不能向资源所有者重复授权", 400);
            }
            using User = service::user::entities::UserEntity;
            auto target = transaction.repository<User>().query_builder();
            target.where(sql::activeId<User>(share.subjectId) && User::column<"status">() == "enabled");
            if (!co_await target.get_exists()) {
                service::common::fail(18010, "包含不存在或已禁用的用户", 400);
            }
        } else {
            using Dept = service::dept::entities::DeptEntity;
            auto target = transaction.repository<Dept>().query_builder();
            target.where(sql::activeId<Dept>(share.subjectId) && Dept::column<"status">() == "enabled");
            if (!co_await target.get_exists()) {
                service::common::fail(18010, "包含不存在或已禁用的部门", 400);
            }
        }
    }
}

} // namespace

// ===== DeviceAccessService =====

ruvia::task<DeviceActor> DeviceAccessService::actor(service::middleware::RequestContext& c, std::string_view userId) {
    auto load = [&c, userId]() {
        return resolveActor(c, userId);
    };
    co_return co_await c.authorization<DeviceActor>("device-actor:" + std::string(userId), std::move(load));
}

ruvia::task<DeviceActor> DeviceAccessService::resolveActor(service::middleware::RequestContext& c, std::string_view userId) {
    const auto roleCode = service::role::entities::RoleEntity::column<"code">("role").to_expr();
    const auto isSuperadmin = roleCode == "superadmin";
    const auto permissions = ruvia::pg_column<service::role::entities::RoleEntity, "permissions">("role");
    const auto allPermissions = isSuperadmin || permissions.json_has_key("*");
    const auto capability = [&](std::string_view value) {
        return allPermissions || permissions.json_has_key(value);
    };
    const auto boolOr = [&](const ruvia::db_expr& expression) {
        return ruvia::db_expr::coalesce({ ruvia::pg_expr::bool_or(expression), sql::boolean(false) });
    };
    auto queryBuilder = db(c).repository<service::user::entities::UserEntity>().query_builder("actor");
    queryBuilder.select({ service::dept::entities::DeptEntity::column<"id">("department").coalesce_text("", "department_id"), { "superadmin", boolOr(isSuperadmin) }, { "can_edit", boolOr(capability("iot:device:edit")) }, { "can_delete", boolOr(capability("iot:device:delete")) }, { "can_share", boolOr(capability("iot:device:share")) }, { "can_command", boolOr(capability("iot:device:command")) }, { "can_group_share", boolOr(capability("iot:device-group:share")) }, service::dept::entities::DeptEntity::column<"materialized_path">("department").coalesce_text("", "department_path") }).join<service::dept::entities::DeptEntity>(ruvia::db_join_type::left, "department", (service::dept::entities::DeptEntity::column<"id">("department") == service::user::entities::UserEntity::column<"department_id">("actor")) && (service::dept::entities::DeptEntity::column<"status">("department") == "enabled") && service::dept::entities::DeptEntity::column<"deleted_at">("department").is_null()).join<service::user::entities::UserRoleEntity>(ruvia::db_join_type::left, "user_role", service::user::entities::UserRoleEntity::column<"user_id">("user_role") == service::user::entities::UserEntity::column<"id">("actor")).join<service::role::entities::RoleEntity>(ruvia::db_join_type::left, "role", (service::role::entities::RoleEntity::column<"id">("role") == service::user::entities::UserRoleEntity::column<"role_id">("user_role")) && (service::role::entities::RoleEntity::column<"status">("role") == "enabled") && service::role::entities::RoleEntity::column<"deleted_at">("role").is_null()).where((service::user::entities::UserEntity::column<"id">("actor").to_expr() == sql::uuid(userId)) && (service::user::entities::UserEntity::column<"status">("actor") == "enabled") && service::user::entities::UserEntity::column<"deleted_at">("actor").is_null()).group_by({ service::user::entities::UserEntity::column<"id">("actor").to_expr(), service::dept::entities::DeptEntity::column<"id">("department").to_expr(), service::dept::entities::DeptEntity::column<"materialized_path">("department").to_expr() });
    const auto row = co_await queryBuilder.get_first<entities::DeviceActorPermissions>();
    if (!row) {
        service::common::fail(service::common::kTokenInvalidErrorCode, "用户状态无效", 401);
    }
    DeviceActor result;
    result.userId = userId;
    result.departmentId = row->get<"department_id">();
    result.departmentPath = row->get<"department_path">();
    result.superadmin = row->get<"superadmin">();
    result.canEdit = row->get<"can_edit">();
    result.canDelete = row->get<"can_delete">();
    result.canShare = row->get<"can_share">();
    result.canCommand = row->get<"can_command">();
    result.canGroupShare = row->get<"can_group_share">();
    co_return result;
}

ruvia::task<DeviceActor> DeviceAccessService::requireGroupOwner(service::middleware::RequestContext& c, std::string_view groupId, std::string_view userId) {
    auto currentActor = co_await actor(c, userId);
    using Group = entities::DeviceGroupEntity;
    auto query = db(c).repository<Group>().query_builder();
    query.select({ { "created_by", sql::text(Group::column<"created_by">().to_expr()) } }).where(sql::activeId<Group>(groupId));
    const auto ownerId = co_await query.get_scalar<std::string>();
    if (!ownerId) {
        service::common::fail(18007, "设备分组不存在", 404);
    }
    if (!currentActor.superadmin && *ownerId != currentActor.userId) {
        service::common::fail(18015, "只能分享自己创建的设备分组", 403);
    }
    co_return currentActor;
}

ruvia::task<DeviceAccessDecision> DeviceAccessService::require(service::middleware::RequestContext& c, std::string_view deviceId, DeviceAccessLevel minimum, std::string_view userId) {
    auto currentActor = co_await actor(c, userId);
    auto queryBuilder = db(c).repository<entities::DeviceEntity>().query_builder("device");
    addScopedDevicesCtes(queryBuilder, currentActor);

    queryBuilder.select({ { kAccessRankColumn, ruvia::db_expr::table_column("device", kAccessRankColumn) } }).from_cte("scoped_device").where(entities::DeviceEntity::column<"id">("device") == deviceId);
    const auto level = rank((co_await queryBuilder.get_scalar<std::int64_t>()).value_or(0));
    if (level == DeviceAccessLevel::none) {
        service::common::fail(18001, "设备不存在", 404);
    }
    if (level < minimum) {
        service::common::fail(18005, "设备权限不足", 403);
    }
    co_return DeviceAccessDecision{ std::move(currentActor), level };
}

ruvia::task<DeviceActor> DeviceAccessService::requireAll(service::middleware::RequestContext& c, std::span<const std::string> deviceIds, DeviceAccessLevel minimum, std::string_view userId) {
    auto currentActor = co_await actor(c, userId);
    if (deviceIds.empty()) {
        co_return currentActor;
    }
    std::vector<std::string_view> uniqueIds(deviceIds.begin(), deviceIds.end());
    std::ranges::sort(uniqueIds);
    uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());
    auto queryBuilder = db(c).repository<entities::DeviceEntity>().query_builder("device");
    addScopedDevicesCtes(queryBuilder, currentActor);
    queryBuilder
        .select({ { kAccessRankColumn, ruvia::db_expr::table_column("device", kAccessRankColumn) } })
        .from_cte("scoped_device")
        .where(entities::DeviceEntity::column<"id">("device").in(uniqueIds));
    const auto ranks = co_await queryBuilder.get_scalars<std::int64_t>();
    if (ranks.size() != uniqueIds.size()) {
        service::common::fail(18001, "设备不存在", 404);
    }
    for (const auto value : ranks) {
        const auto level = rank(value);
        if (level == DeviceAccessLevel::none) {
            service::common::fail(18001, "设备不存在", 404);
        }
        if (level < minimum) {
            service::common::fail(18005, "设备权限不足", 403);
        }
    }
    co_return currentActor;
}

ruvia::db_expr DeviceAccessService::subjectGrantPredicate(const DeviceActor& actor, std::string_view grantAlias, std::string_view deptAlias) {
    using Grant = service::auth::entities::ResourceGrantEntity;
    using Dept = service::dept::entities::DeptEntity;
    const auto userCond = (Grant::column<"subject_type">(grantAlias).to_expr() == "user") && (Grant::column<"subject_id">(grantAlias).to_expr() == sql::uuid(actor.userId));
    if (actor.departmentPath.empty()) {
        return userCond;
    }
    const auto deptCond = (Grant::column<"subject_type">(grantAlias).to_expr() == "dept") && (Dept::column<"id">(deptAlias).is_not_null() && ruvia::db_expr::call("starts_with", { ruvia::db_expr::value(actor.departmentPath), Dept::column<"materialized_path">(deptAlias).to_expr() }).is_true());
    return userCond || deptCond;
}

DeviceAccessService::ScopedDevicesCtes DeviceAccessService::buildScopedDevicesCtes(const DeviceActor& actor) {
    using Grant = service::auth::entities::ResourceGrantEntity;
    using Dept = service::dept::entities::DeptEntity;
    using Group = entities::DeviceGroupEntity;
    using Device = entities::DeviceEntity;

    ScopedDevicesCtes ctes{};
    ruvia::db_query sharedRecursive;
    ctes.sharedGroupAccess
        .select({ Group::column<"id">("granted_group").to_expr(), accessLevelRank(Grant::column<"actions">("access_grant").to_expr()) })
        .from(Grant::table_name(), "access_grant")
        .join(ruvia::db_join_type::inner, Group::table_name(), "granted_group", sql::text(Group::column<"id">("granted_group").to_expr()) == Grant::column<"resource_id">("access_grant").to_expr() && Group::column<"deleted_at">("granted_group").is_null())
        .join(ruvia::db_join_type::left, Dept::table_name(), "grant_dept", Grant::column<"subject_type">("access_grant") == "dept" && Dept::column<"id">("grant_dept") == Grant::column<"subject_id">("access_grant") && Dept::column<"deleted_at">("grant_dept").is_null())
        .where((Grant::column<"resource_type">("access_grant") == "device_group") && subjectGrantPredicate(actor, "access_grant", "grant_dept").is_true() && sql::boolean(actor.superadmin).is_false());
    sharedRecursive
        .select({ Group::column<"id">("child").to_expr(), ruvia::db_expr::table_column("shared", kAccessRankColumn) })
        .from(Group::table_name(), "child")
        .join(ruvia::db_join_type::inner, "shared_group_access", "shared", ruvia::db_expr::table_column("shared", "group_id") == Group::column<"parent_id">("child").to_expr())
        .where(Group::column<"deleted_at">("child").is_null());
    ctes.sharedGroupAccess.combine(ruvia::db_set_operation::union_, sharedRecursive);

    ctes.groupAccess
        .select({ ruvia::db_expr::column("group_id"), (ruvia::db_expr::max)(ruvia::db_expr::column(kAccessRankColumn)).as("access_rank") })
        .from("shared_group_access")
        .group_by({ ruvia::db_expr::column("group_id") });

    ctes.deviceAccess
        .select({ Grant::column<"resource_id">("access_grant").as("device_id"), (ruvia::db_expr::max)(accessLevelRank(Grant::column<"actions">("access_grant").to_expr())).as("access_rank") })
        .from(Grant::table_name(), "access_grant")
        .join(ruvia::db_join_type::left, Dept::table_name(), "grant_dept", Grant::column<"subject_type">("access_grant") == "dept" && Dept::column<"id">("grant_dept") == Grant::column<"subject_id">("access_grant") && Dept::column<"deleted_at">("grant_dept").is_null())
        .where((Grant::column<"resource_type">("access_grant") == "device") && subjectGrantPredicate(actor, "access_grant", "grant_dept").is_true() && sql::boolean(actor.superadmin).is_false())
        .group_by({ Grant::column<"resource_id">("access_grant").to_expr() });

    const auto owned = sql::boolean(actor.superadmin).is_true() || (Device::column<"created_by">("source").to_expr() == sql::uuid(actor.userId));
    const auto inherited = ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("device_access", kAccessRankColumn), sql::integer(0) }), ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("group_access", kAccessRankColumn), sql::integer(0) }) });
    ctes.scopedDevice
        .select({ Device::column<"id">("source").to_expr(), Device::column<"name">("source").to_expr(), Device::column<"link_id">("source").to_expr(), Device::column<"protocol_config_id">("source").to_expr(), Device::column<"group_id">("source").to_expr(), Device::column<"status">("source").to_expr(), Device::column<"protocol_params">("source").to_expr(), Device::column<"remark">("source").to_expr(), Device::column<"created_by">("source").to_expr(), Device::column<"created_at">("source").to_expr(), Device::column<"updated_at">("source").to_expr(), Device::column<"deleted_at">("source").to_expr(), Device::column<"protocol_address">("source").to_expr(), Device::column<"debug_enabled">("source").to_expr(), ruvia::db_expr::case_when({ { owned, sql::integer(4) } }, inherited) })
        .from(Device::table_name(), "source")
        .join(ruvia::db_join_type::left, "device_access", "device_access", ruvia::db_expr::table_column("device_access", "device_id") == sql::text(Device::column<"id">("source").to_expr()))
        .join_using(ruvia::db_join_type::left, "group_access", { Device::column_name<"group_id">() })
        .where(Device::column<"deleted_at">("source").is_null());

    return ctes;
}

DeviceAccessService::VisibleGroupsCtes DeviceAccessService::buildVisibleGroupsCtes(const DeviceActor& actor) {
    using Grant = service::auth::entities::ResourceGrantEntity;
    using Dept = service::dept::entities::DeptEntity;
    using Group = entities::DeviceGroupEntity;
    using Device = entities::DeviceEntity;

    VisibleGroupsCtes ctes{};
    ruvia::db_query sharedRecursive;
    ctes.sharedGroupTree
        .select(Group::column<"id">("granted_group").to_expr())
        .from(Grant::table_name(), "access_grant")
        .join(ruvia::db_join_type::inner, Group::table_name(), "granted_group", sql::text(Group::column<"id">("granted_group").to_expr()) == Grant::column<"resource_id">("access_grant").to_expr() && Group::column<"deleted_at">("granted_group").is_null())
        .join(ruvia::db_join_type::left, Dept::table_name(), "grant_dept", Grant::column<"subject_type">("access_grant") == "dept" && Dept::column<"id">("grant_dept") == Grant::column<"subject_id">("access_grant") && Dept::column<"deleted_at">("grant_dept").is_null())
        .where((Grant::column<"resource_type">("access_grant") == "device_group") && subjectGrantPredicate(actor, "access_grant", "grant_dept").is_true());
    sharedRecursive
        .select(Group::column<"id">("child").to_expr())
        .from(Group::table_name(), "child")
        .join(ruvia::db_join_type::inner, "shared_group_tree", "parent", ruvia::db_expr::table_column("parent", "id") == Group::column<"parent_id">("child").to_expr())
        .where(Group::column<"deleted_at">("child").is_null());
    ctes.sharedGroupTree.combine(ruvia::db_set_operation::union_, sharedRecursive);

    ctes.visibleGroup
        .select(Device::column<"group_id">("scoped").to_expr())
        .from("scoped_device", "scoped")
        .where((ruvia::db_expr::table_column("scoped", kAccessRankColumn) > sql::integer(0)) && Device::column<"group_id">("scoped").is_not_null());
    ruvia::db_query ownedGroups;
    ownedGroups.select(Group::column<"id">("owned").to_expr())
        .from(Group::table_name(), "owned")
        .where(Group::column<"deleted_at">("owned").is_null() && (sql::boolean(actor.superadmin).is_true() || (Group::column<"created_by">("owned").to_expr() == sql::uuid(actor.userId))));
    ruvia::db_query sharedGroups;
    sharedGroups.select(ruvia::db_expr::table_column("shared", "id"))
        .from("shared_group_tree", "shared");
    ctes.visibleGroup.combine(ruvia::db_set_operation::union_, ownedGroups)
        .combine(ruvia::db_set_operation::union_, sharedGroups);

    ruvia::db_query parents;
    parents.select(Group::column<"parent_id">("parent").to_expr())
        .from(Group::table_name(), "parent")
        .join(ruvia::db_join_type::inner, "visible_group", "visible", ruvia::db_expr::table_column("visible", "id") == Group::column<"id">("parent").to_expr())
        .where(Group::column<"parent_id">("parent").is_not_null() && Group::column<"deleted_at">("parent").is_null());
    ctes.visibleGroup.combine(ruvia::db_set_operation::union_, parents);

    return ctes;
}

ruvia::db_expr DeviceAccessService::accessLevelRank(const ruvia::db_expr& level) {
    const auto has = [&](std::string_view action) {
        return ruvia::pg_expr::json_has_key(level, action);
    };
    return ruvia::db_expr::case_when(
        {
            { has("manage"), sql::integer(4) },
            { ruvia::pg_expr::json_has_any_key(level, { "control", "write" }), sql::integer(2) },
            { has("read"), sql::integer(1) },
        },
        sql::integer(0)
    );
}

ruvia::db_expr DeviceAccessService::remoteControlEnabled(const ruvia::db_expr& params) {
    const std::string_view key = "remote_control";
    const auto hasKey = ruvia::pg_expr::json_has_key(params, key);
    const auto value = ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(params, "remote_control"), ruvia::db_expr::value("") }) });
    return ruvia::db_expr::case_when({ { hasKey, ruvia::db_expr::case_when({ { value == "true", sql::boolean(true) }, { value == "t", sql::boolean(true) }, { value == "1", sql::boolean(true) }, { value == "yes", sql::boolean(true) }, { value == "y", sql::boolean(true) }, { value == "on", sql::boolean(true) } }, sql::boolean(false)) } }, sql::boolean(true));
}

DeviceAccessCapabilities DeviceAccessService::capabilities(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl) {
    const auto rankValue = static_cast<std::int64_t>(level);
    DeviceAccessCapabilities result;
    result.canEdit = actor.canEdit && level == DeviceAccessLevel::owner;
    result.canDelete = actor.canDelete && level == DeviceAccessLevel::owner;
    result.canShare = actor.canShare && level == DeviceAccessLevel::owner;
    result.canCommand = actor.canCommand && remoteControl &&
        rankValue >= rankValueOf(DeviceAccessLevel::operate);
    result.accessLevel = name(level);
    return result;
}

DeviceAccessLevel DeviceAccessService::rank(std::string_view value) {
    return rank(service::utils::parseInt64(std::optional<std::string_view>{ value }).value_or(0));
}

DeviceAccessLevel DeviceAccessService::rank(std::int64_t parsed) {
    if (parsed >= rankValueOf(DeviceAccessLevel::owner)) {
        return DeviceAccessLevel::owner;
    }
    if (parsed == rankValueOf(DeviceAccessLevel::operate)) {
        return DeviceAccessLevel::operate;
    }
    if (parsed == rankValueOf(DeviceAccessLevel::view)) {
        return DeviceAccessLevel::view;
    }
    return DeviceAccessLevel::none;
}

// ===== DeviceService =====

ruvia::task<void> DeviceService::touchDebug(ruvia::redis_executor redis, std::string_view id) {
    co_await service::link::DebugIdle::touch(redis, debugIdleKeys(id));
}

ruvia::task<DevicePageDataDto> DeviceService::list(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds) {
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

ruvia::task<DeviceRealtimePageDto> DeviceService::realtime(service::middleware::RequestContext& c, const std::vector<std::string>* onlyIds, RealtimeView view) {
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

ruvia::task<std::vector<std::string>> DeviceService::devicesReferencing(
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

ruvia::task<DeviceItemDto> DeviceService::detail(service::middleware::RequestContext& c, std::string_view id) {
    return loadDetail(c, id);
}

ruvia::task<ruvia::model_boxed_array<ModbusPoint>> DeviceService::modbusPoints(service::middleware::RequestContext& c, std::string_view id) {
    MqttUnreportedPoints unreported;
    const auto device = co_await loadDetail(c, id, &unreported);
    if (str(device.get<"status">()) != "enabled") {
        service::common::fail(18001, "设备不存在或未启用", 404);
    }
    using Operation = std::pair<std::string, std::string>;
    std::map<std::string, std::vector<Operation>, std::less<>> operationsByPoint;
    std::map<std::string, std::string, std::less<>> operationTypeByPoint;
    if (const auto& operations = device.get<"commandOperations">(); device.get<"canCommand">().value_or(false) && operations) {
        for (const auto& operation : *operations) {
            if (const auto& elements = operation.get<"elements">()) {
                for (const auto& element : *elements) {
                    if (const auto& elementId = element.get<"elementId">(); elementId && !elementId->view().empty()) {
                        const Operation item{ str(operation.get<"mqttMessageId">()), str(operation.get<"name">()) };
                        auto& entries = operationsByPoint[std::string(elementId->view())];
                        if (std::ranges::find(entries, item) == entries.end()) {
                            entries.push_back(item);
                        }
                        if (const auto dataType = str(element.get<"dataType">()); !dataType.empty()) {
                            operationTypeByPoint.try_emplace(std::string(elementId->view()), dataType);
                        }
                    }
                }
            }
        }
    }
    ruvia::model_boxed_array<ModbusPoint> result;
    if (const auto& elements = device.get<"elements">()) {
        for (const auto& element : *elements) {
            const auto pointId = str(element.get<"id">());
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
            auto dataType = str(element.get<"dataType">());
            if (dataType.empty()) {
                if (const auto found = operationTypeByPoint.find(pointId); found != operationTypeByPoint.end()) {
                    dataType = found->second;
                }
            }
            result.emplace_back()
                .set<"id">(pointId)
                .set<"name">(str(element.get<"name">()))
                .set<"unit">(str(element.get<"unit">()))
                .set<"dataType">(std::move(dataType))
                .set<"readable">(readable)
                .set<"operations">(std::move(operations));
        }
    }
    co_return result;
}

ruvia::task<std::string> DeviceService::history(service::middleware::RequestContext& c, std::string_view id, const DeviceHistoryQuery& body) {
    const auto& requestedPage = body.get<"page">();
    const auto& requestedPageSize = body.get<"pageSize">();
    if (static_cast<bool>(requestedPage) != static_cast<bool>(requestedPageSize)) {
        service::common::fail(service::common::kValidationErrorCode, "page 与 pageSize 须同时传入；同时省略时按时间范围返回全部记录", 400);
    }
    (void)co_await DeviceAccessService::require(c, id, DeviceAccessLevel::view, c.userId);
    const auto start = body.get<"startTime">().view();
    const auto end = body.get<"endTime">().view();
    const auto page = requestedPage ? std::optional<HistoryPage>(HistoryPage{ .page = static_cast<std::int64_t>(*requestedPage), .pageSize = static_cast<std::int64_t>(*requestedPageSize) })
                                    : std::nullopt;

    std::string payload{ "{\"list\":[],\"total\":0}" };
    std::int64_t total = 0;
    try {
        if (auto row = co_await historyQuery(db(c), id, start, end, page).get_first<entities::DeviceHistoryPage>()) {
            total = row->get<"total">();
            payload = std::move(*row).take<"payload">();
        }
    } catch (const std::exception&) {
        service::common::fail(18002, "时间范围格式错误", 400);
    }
    if (!page && total > kHistoryRangeRecordLimit) {
        service::common::fail(18002, "所选时间范围内历史记录超过 " + std::to_string(kHistoryRangeRecordLimit) + " 条，请缩小时间范围", 400);
    }
    co_return payload;
}

ruvia::task<ruvia::model_boxed_array<DeviceOptionDto>> DeviceService::options(service::middleware::RequestContext& c) {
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

ruvia::task<void> DeviceService::create(service::middleware::RequestContext& c, const CreateDeviceBody& input) {
    const std::string deviceCode(input.get<"deviceCode">().view());
    const auto [id, edgeNodeId] = co_await db(c).in_transaction([&c, &input, &deviceCode](ruvia::db_transaction& transaction) -> ruvia::task<std::pair<std::string, std::string>> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        const auto& body = input;
        std::string resolvedLinkId = str(body.get<"linkId">());
        if (body.get<"edgeConnection">()) {
            if (!resolvedLinkId.empty()) {
                service::common::fail(18002, "本地链路和边缘连接不能同时配置", 400);
            }
            const auto endpointId = co_await service::link::LinkService::configureDeviceEndpoint(c, transaction, *body.get<"edgeConnection">());
            resolvedLinkId = endpointId;
        }

        co_await validate(transaction, resolvedLinkId, body, true);
        co_await ensureUnique(transaction, resolvedLinkId, body, std::nullopt);
        co_await validateRuntimeIdentity(transaction, resolvedLinkId, body, std::nullopt);
        auto id = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
        const std::string name(body.get<"name">().view());
        const std::string linkId = resolvedLinkId;
        auto channelQueryBuilder = transaction.repository<service::link::entities::LinkEntity>().query_builder();
        channelQueryBuilder.select({ { "edge_node_id", ruvia::db_expr::coalesce({ sql::text(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">())), ruvia::db_expr::value("") }) }, service::link::entities::LinkEntity::column<"protocol">().select() }).where((ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">()) == sql::uuid(linkId)) && ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"deleted_at">()).is_null());
        const auto channel = co_await channelQueryBuilder.get_first();
        if (!channel) {
            service::common::fail(18003, "通道不存在", 400);
        }
        std::string edgeNodeId(channel->get<"edge_node_id">());
        const std::string targetId = str(body.get<"targetId">());
        const std::string protocolConfigId(body.get<"protocolConfigId">().view());
        const std::string groupId = str(body.get<"groupId">());
        const std::string status = body.get<"status">() ? std::string(body.get<"status">()->view()) : "enabled";
        const std::int64_t onlineTimeout =
            body.get<"onlineTimeout">() ? static_cast<std::int64_t>(*body.get<"onlineTimeout">()) : 300;
        const std::string remoteControl =
            (!body.get<"remoteControl">() || *body.get<"remoteControl">()) ? "true" : "false";
        const std::string modbusMode = str(body.get<"modbusMode">());
        const std::string slaveId =
            body.get<"slaveId">() ? std::to_string(static_cast<std::int64_t>(*body.get<"slaveId">())) : "";
        const std::string timezone = (body.get<"timezone">() && !body.get<"timezone">()->view().empty())
            ? std::string(body.get<"timezone">()->view())
            : std::string(service::message::device::kDefaultTimezone);
        const std::string heartbeat = packetJson(body.get<"heartbeat">());
        const std::string registration =
            edgeNodeId.empty() ? packetJson(body.get<"registration">()) : R"({"mode":"OFF"})";
        const std::string remark = str(body.get<"remark">());

        const auto jsonb = [&](std::string_view value) {
            return ruvia::db_expr::value(value).cast(ruvia::db_data_type::jsonb);
        };
        const auto emptyPacket = jsonb(R"({"mode":"OFF"})");
        auto protocolParams = ruvia::pg_expr::jsonb_strip_nulls(ruvia::pg_expr::jsonb_build_object({ sql::text("device_code"), sql::text(ruvia::db_expr::value(deviceCode)), sql::text("target_id"), ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(targetId)), ruvia::db_expr::value("")), sql::text("online_timeout"), ruvia::db_expr::value(onlineTimeout).cast(ruvia::db_data_type::integer), sql::text("remote_control"), ruvia::db_expr::value(remoteControl == "true").cast(ruvia::db_data_type::boolean), sql::text("modbus_mode"), ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(modbusMode)), ruvia::db_expr::value("")), sql::text("slave_id"), ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(slaveId)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::integer), sql::text("timezone"), sql::text(ruvia::db_expr::value(timezone)), sql::text("heartbeat"), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(heartbeat)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::jsonb), emptyPacket }), sql::text("registration"), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(registration)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::jsonb), emptyPacket }) }));
        protocolParams = ruvia::pg_expr::json_concat(protocolParams, ruvia::pg_expr::jsonb_build_object({ sql::text("parameters"), jsonb(body.get<"parameters">() ? body.get<"parameters">()->view() : "{}") }));
        if (body.get<"sortOrder">()) {
            protocolParams = ruvia::pg_expr::json_concat(protocolParams, ruvia::pg_expr::jsonb_build_object({ sql::text("sort_order"), ruvia::db_expr::value(static_cast<std::int64_t>(*body.get<"sortOrder">())).cast(ruvia::db_data_type::integer) }));
        }
        const std::array<std::string_view, 9> insertColumns{ entities::DeviceEntity::column_name<"id">(), entities::DeviceEntity::column_name<"name">(), entities::DeviceEntity::column_name<"link_id">(), entities::DeviceEntity::column_name<"protocol_config_id">(), entities::DeviceEntity::column_name<"group_id">(), entities::DeviceEntity::column_name<"status">(), entities::DeviceEntity::column_name<"protocol_params">(), entities::DeviceEntity::column_name<"remark">(), entities::DeviceEntity::column_name<"created_by">() };
        auto insertBuilder = transaction.repository<entities::DeviceEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ sql::uuid(id), ruvia::db_expr::value(name), sql::uuid(linkId), sql::uuid(protocolConfigId), sql::nullableUuid(groupId), ruvia::db_expr::value(status), protocolParams, ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(remark)), ruvia::db_expr::value("")), sql::uuid(c.userId) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        if (channel->get<"protocol">() == "ExternalIO") {
            DeviceExternalIoBody io{};
            io.set<"protocolConfigId">(protocolConfigId);
            validateStandaloneIo(body, protocolConfigId);
            co_await saveExternalIo(transaction, id, linkId, protocolConfigId, io);
        } else if (body.get<"externalIo">()) {
            co_await saveExternalIo(transaction, id, linkId, protocolConfigId, *body.get<"externalIo">());
        }
        co_await requireEdgeDerivedFunctions(transaction, id);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "device",
            id
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "created", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        co_return std::pair{ std::move(id), std::move(edgeNodeId) };
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
            .initializeDevice(service::common::connectionContext(c), id, deviceCode);
    } catch (const std::exception& error) {
        // PostgreSQL is authoritative; startup hydration or the first report repairs Redis.
        LOG_WARN << "device telemetry initialize failed: device=" << id << " error=" << error.what();
    }
    if (!edgeNodeId.empty()) {
        (void)co_await service::common::queueEdgeSnapshot(c, edgeNodeId, c.userId);
    }
}

ruvia::task<ruvia::model_boxed_array<DeviceDebugAcquisitionDto>> DeviceService::debugPackets(service::middleware::RequestContext& c, std::string_view id) {
    (void)co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner, c.userId);
    co_await touchDebug(redis(c), id);
    co_return co_await service::link::LinkService::readDebugPackets<DeviceDebugAcquisitionDto, DeviceDebugPacketDto>(
        c,
        service::message::packet_log::deviceIndexKey(id)
    );
}

ruvia::task<void> DeviceService::setDebug(service::middleware::RequestContext& c, std::string_view id, bool enabled) {
    (void)co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner, c.userId);
    co_await db(c).in_transaction([&c, id, enabled](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto queryBuilder = transaction.repository<entities::DeviceEntity>().update_builder();
        queryBuilder.set(entities::DeviceEntity::column<"debug_enabled">().set(enabled)).set(entities::DeviceEntity::column<"updated_at">().set_now()).where(entities::DeviceEntity::column<"id">() == id && entities::DeviceEntity::column<"deleted_at">().is_null());
        (void)co_await queryBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    if (enabled) {
        co_await touchDebug(redis(c), id);
        service::link::DebugIdle::watch(
            c.worker_state<ruvia::web_worker_ref>(),
            debugIdleKeys(id),
            std::string(id),
            [](ruvia::web_worker_context& ctx, std::string_view deviceId) -> ruvia::task<void> {
                return DeviceService::disableExpiredDebug(ctx, deviceId);
            }
        );
    } else {
        co_await service::link::DebugIdle::clear(redis(c), debugIdleKeys(id));
    }
    const auto device = co_await detail(c, id);
    if (device.get<"edgeNodeId">() && !device.get<"edgeNodeId">()->view().empty()) {
        (void)co_await service::common::queueEdgeSnapshot(c, device.get<"edgeNodeId">()->view(), c.userId);
    }
}

ruvia::task<void> DeviceService::reorder(service::middleware::RequestContext& c, const ReorderDevicesBody& body) {
    std::vector<std::string> ids;
    std::set<std::string, std::less<>> seen;
    ids.reserve(body.get<"deviceIds">().size());
    for (const auto& entry : body.get<"deviceIds">()) {
        const auto id = entry.view();
        if (!ruvia::uuid::try_parse(id) || !seen.emplace(id).second) {
            service::common::fail(18002, "设备排序列表包含无效或重复的设备 ID", 400);
        }
        ids.emplace_back(id);
    }
    (void)co_await DeviceAccessService::requireAll(c, ids, DeviceAccessLevel::owner, c.userId);
    co_await db(c).in_transaction([&body, &ids](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        if (body.is_present<"groupId">() && body.get<"groupId">() &&
            !body.get<"groupId">()->view().empty()) {
            auto groupBuilder = transaction.repository<entities::DeviceGroupEntity>().query_builder();
            groupBuilder.select({ { "value0", sql::integer(1) } })
                .where((ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(body.get<"groupId">()->view())) && ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
            if (!co_await groupBuilder.get_exists()) {
                service::common::fail(18003, "设备分组不存在", 400);
            }
        }
        if (!ids.empty()) {
            const bool updateGroup = body.is_present<"groupId">();
            const std::string_view groupId =
                (updateGroup && body.get<"groupId">()) ? body.get<"groupId">()->view() : std::string_view{};
            std::vector<ruvia::db_case_branch> branches;
            branches.reserve(ids.size());
            for (std::size_t index = 0; index < ids.size(); ++index) {
                branches.push_back({ ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(ids[index]), ruvia::db_expr::value(static_cast<std::int64_t>(index)).cast(ruvia::db_data_type::big_int) });
            }
            auto updateBuilder = transaction.repository<entities::DeviceEntity>().update_builder();
            const auto params = ruvia::db_expr::column(entities::DeviceEntity::column_name<"protocol_params">());
            const auto sortOrderExpr = ruvia::db_expr::case_when(branches);
            const auto nextParams = ruvia::pg_expr::jsonb_set(params, { "sort_order" }, ruvia::db_expr::call("to_jsonb", { sortOrderExpr }));
            updateBuilder.set(entities::DeviceEntity::column<"protocol_params">().set(nextParams))
                .set(entities::DeviceEntity::column<"updated_at">().set_now());
            if (updateGroup) {
                updateBuilder.set(entities::DeviceEntity::column<"group_id">().set(sql::nullableUuid(groupId)));
            }
            updateBuilder.where(entities::DeviceEntity::column<"id">().in(ids) && entities::DeviceEntity::column<"deleted_at">().is_null());
            (void)co_await updateBuilder.execute();
        }
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> DeviceService::disableExpiredDebug(ruvia::web_worker_context& c, std::string_view id) {
    if (co_await service::link::DebugIdle::leased(ruvia::redis(c), debugIdleKeys(id))) {
        co_return;
    }
    auto lookupBuilder = ruvia::db(c).repository<entities::DeviceEntity>().query_builder("d");
    lookupBuilder.select({ entities::DeviceEntity::column<"debug_enabled">("d").select(), entities::DeviceEntity::column<"created_by">("d").select(), service::link::entities::LinkEntity::column<"edge_node_id">("l").coalesce_text() }).join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", service::link::entities::LinkEntity::column<"id">("l") == entities::DeviceEntity::column<"link_id">("d")).where((entities::DeviceEntity::column<"id">("d").to_expr() == sql::uuid(id)) && entities::DeviceEntity::column<"deleted_at">("d").is_null());
    const auto debug = co_await lookupBuilder.get_first<entities::DeviceDebugState>();
    if (!debug || !debug->get<"debug_enabled">()) {
        co_return;
    }
    const auto& actor = debug->get<"created_by">();
    const auto& edgeNodeId = debug->get<"edge_node_id">();
    co_await ruvia::db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto queryBuilder = transaction.repository<entities::DeviceEntity>().update_builder();
        queryBuilder.set(entities::DeviceEntity::column<"debug_enabled">().set(false)).set(entities::DeviceEntity::column<"updated_at">().set_now()).where(entities::DeviceEntity::column<"id">() == id && entities::DeviceEntity::column<"deleted_at">().is_null());
        (void)co_await queryBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    if (!edgeNodeId.empty() && ruvia::uuid::try_parse(actor)) {
        (void)co_await service::common::queueEdgeSnapshot(c, edgeNodeId, actor);
    }
}

ruvia::task<void> DeviceService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceBody& input) {
    const auto& body = input;
    (void)co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner, c.userId);
    const auto current = co_await currentConnection(c, id);
    const auto& currentEdgeNodeId = current.get<"edge_node_id">();
    const auto targetEdgeNodeId = co_await db(c).in_transaction([&c, id, &body, &current, &currentEdgeNodeId](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
        std::string resolvedLinkId = str(body.get<"linkId">());
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        co_await lockConnectionNodes(transaction, currentEdgeNodeId, body.get<"edgeConnection">() ? str(body.get<"edgeConnection">()->get<"edgeNodeId">()) : std::string{});
        if (body.get<"edgeConnection">()) {
            if (!resolvedLinkId.empty()) {
                service::common::fail(18002, "本地链路和边缘连接不能同时配置", 400);
            }
            const auto endpointId = co_await service::link::LinkService::configureDeviceEndpoint(c, transaction, *body.get<"edgeConnection">(), id);
            resolvedLinkId = endpointId;
        }
        const auto& currentLinkId = current.get<"link_id">();
        const auto& currentProtocolConfigId = current.get<"protocol_config_id">();
        const auto& currentExecution = current.get<"execution">();
        const auto& targetLinkId = resolvedLinkId.empty() ? currentLinkId : resolvedLinkId;
        co_await validate(transaction, targetLinkId, body, false, currentProtocolConfigId);
        const std::string_view targetProtocolConfigId = body.get<"protocolConfigId">() ? body.get<"protocolConfigId">()->view() : std::string_view(currentProtocolConfigId);
        using Link = service::link::entities::LinkEntity;
        auto targetQueryBuilder = linkProtocolQuery(transaction, targetLinkId, targetProtocolConfigId);
        targetQueryBuilder.select({ Link::column<"edge_node_id">("l").coalesce_text(), Link::column<"protocol">("l").select() });
        const auto target = co_await targetQueryBuilder.get_first();
        if (!target) {
            service::common::fail(18003, "通道或设备类型不存在，或协议不一致", 400);
        }
        const auto& targetEdgeNodeId = target->get<"edge_node_id">();
        const bool targetEdge = !targetEdgeNodeId.empty();
        const bool connectionChanged = targetLinkId != currentLinkId || targetProtocolConfigId != currentProtocolConfigId;
        auto externalIo = co_await loadExternalIo(transaction, id);
        const DeviceExternalIoBody* ioConfiguration = externalIo ? &*externalIo : nullptr;
        const bool standaloneIo = target->get<"protocol">() == "ExternalIO";
        DeviceExternalIoBody standaloneConfiguration{};
        if (standaloneIo) {
            validateStandaloneIo(body, targetProtocolConfigId);
            standaloneConfiguration.set<"protocolConfigId">(targetProtocolConfigId);
            ioConfiguration = &standaloneConfiguration;
        } else if (body.is_present<"externalIo">()) {
            ioConfiguration = body.get<"externalIo">() ? &*body.get<"externalIo">() : nullptr;
        }
        const bool ioChanged = connectionChanged || body.is_present<"externalIo">() || (standaloneIo && !externalIo);
        if (ioChanged && externalIo) {
            co_await clearExternalIo(transaction, id);
        }
        co_await ensureUnique(transaction, resolvedLinkId, body, std::string(id));
        co_await validateRuntimeIdentity(transaction, resolvedLinkId, body, std::string(id));

        auto updateBuilder = transaction.repository<entities::DeviceEntity>().update_builder();

        bool changed = false;
        const auto assign = [&](std::string_view column, const ruvia::db_expr& value) {
            updateBuilder.set(ruvia::db_assignment{ column, value });
            changed = true;
        };
        if (body.get<"name">()) {
            assign("name", ruvia::db_expr::value(body.get<"name">()->view()));
        }
        if (targetLinkId != currentLinkId) {
            assign("link_id", sql::uuid(targetLinkId));
        }
        if (body.get<"protocolConfigId">()) {
            assign("protocol_config_id", sql::uuid(targetProtocolConfigId));
        }
        if (body.get<"groupId">()) {
            assign("group_id", sql::nullableUuid(body.get<"groupId">()->view()));
        }
        if (body.get<"status">()) {
            assign("status", ruvia::db_expr::value(body.get<"status">()->view()));
        }
        auto protocolParams = ruvia::db_expr::column(entities::DeviceEntity::column_name<"protocol_params">());
        const auto jsonValue = [&](std::string_view key, const ruvia::db_expr& value) {
            protocolParams = ruvia::pg_expr::jsonb_set(protocolParams, { key }, ruvia::db_expr::call("to_jsonb", { value }));
            changed = true;
        };
        const auto jsonDocument = [&](std::string_view key, std::string_view value) {
            protocolParams = ruvia::pg_expr::jsonb_set(protocolParams, { key }, ruvia::db_expr::value(value).cast(ruvia::db_data_type::jsonb));
            changed = true;
        };
        if (body.get<"parameters">()) {
            jsonDocument("parameters", body.get<"parameters">()->view());
        }
        if (body.get<"deviceCode">()) {
            jsonValue("device_code", sql::text(ruvia::db_expr::value(body.get<"deviceCode">()->view())));
        }
        if (body.get<"targetId">()) {
            jsonValue("target_id", sql::text(ruvia::db_expr::value(body.get<"targetId">()->view())));
        } else if (connectionChanged) {
            protocolParams = ruvia::pg_expr::json_delete(protocolParams, "target_id");
            changed = true;
        }
        if (body.get<"onlineTimeout">()) {
            jsonValue("online_timeout", ruvia::db_expr::value(static_cast<std::int64_t>(*body.get<"onlineTimeout">())).cast(ruvia::db_data_type::big_int));
        }
        if (body.get<"remoteControl">()) {
            jsonValue("remote_control", ruvia::db_expr::value(static_cast<bool>(*body.get<"remoteControl">())).cast(ruvia::db_data_type::boolean));
        }
        if (body.get<"modbusMode">()) {
            jsonValue("modbus_mode", sql::text(ruvia::db_expr::value(body.get<"modbusMode">()->view())));
        }
        if (body.get<"slaveId">()) {
            jsonValue("slave_id", ruvia::db_expr::value(static_cast<std::int64_t>(*body.get<"slaveId">())).cast(ruvia::db_data_type::big_int));
        }
        if (body.get<"timezone">()) {
            jsonValue("timezone", sql::text(ruvia::db_expr::value(body.get<"timezone">()->view())));
        }
        if (body.get<"sortOrder">()) {
            jsonValue("sort_order", ruvia::db_expr::value(static_cast<std::int64_t>(*body.get<"sortOrder">())).cast(ruvia::db_data_type::big_int));
        }
        std::string heartbeat;
        if (body.get<"heartbeat">()) {
            heartbeat = packetJson(body.get<"heartbeat">());
            jsonDocument("heartbeat", heartbeat);
        }
        std::string registration;
        if (targetEdge) {
            registration = R"({"mode":"OFF"})";
            jsonDocument("registration", registration);
        } else if (body.get<"registration">()) {
            registration = packetJson(body.get<"registration">());
            jsonDocument("registration", registration);
        }
        if (changed) {
            assign("protocol_params", protocolParams);
        }
        if (body.get<"remark">()) {
            assign("remark", ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(body.get<"remark">()->view())), ruvia::db_expr::value("")));
        }

        if (changed) {
            assign("updated_at", ruvia::db_expr::now());
            updateBuilder.where(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(id));
            (void)co_await updateBuilder.execute();
        }
        if (ioConfiguration && ioChanged) {
            co_await saveExternalIo(transaction, id, targetLinkId, targetProtocolConfigId, *ioConfiguration);
        }
        if (ioChanged) {
            co_await requireEdgeDerivedFunctions(transaction, id);
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        if (connectionChanged && currentExecution == "edge") {
            co_await service::link::LinkService::retireUnusedDeviceEndpoint(c, transaction, currentLinkId);
        }
        co_return targetEdgeNodeId;
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
            .projectDevice(service::common::connectionContext(c), id);
    } catch (const std::exception& error) {
        // PostgreSQL remains authoritative; startup hydration repairs Redis read models.
        LOG_WARN << "device telemetry project failed: device=" << id << " error=" << error.what();
    }
    if (!currentEdgeNodeId.empty()) {
        (void)co_await service::common::queueEdgeSnapshot(c, currentEdgeNodeId, c.userId);
    }
    if (!targetEdgeNodeId.empty() && targetEdgeNodeId != currentEdgeNodeId) {
        (void)co_await service::common::queueEdgeSnapshot(c, targetEdgeNodeId, c.userId);
    }
}

ruvia::task<void> DeviceService::remove(service::middleware::RequestContext& c, std::string_view id) {
    (void)co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner, c.userId);
    const auto current = co_await currentConnection(c, id);
    const auto& edgeNodeId = current.get<"edge_node_id">();
    co_await db(c).in_transaction([&c, id, &current, &edgeNodeId](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        co_await lockConnectionNodes(transaction, edgeNodeId, {});
        auto removeQueryBuilder = transaction.repository<entities::DeviceEntity>().update_builder();
        removeQueryBuilder.set(entities::DeviceEntity::column<"deleted_at">().set_now()).set(entities::DeviceEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(id));
        (void)co_await removeQueryBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "deleted", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        if (!edgeNodeId.empty()) {
            co_await service::link::LinkService::retireUnusedDeviceEndpoint(c, transaction, current.get<"link_id">());
        }
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
            .eraseDevice(service::common::connectionContext(c), id);
    } catch (const std::exception& error) {
        // The next startup hydration removes stale Redis state for deleted devices.
        LOG_WARN << "device telemetry erase failed: device=" << id << " error=" << error.what();
    }
    if (!edgeNodeId.empty()) {
        (void)co_await service::common::queueEdgeSnapshot(c, edgeNodeId, c.userId);
    }
}

ruvia::task<ruvia::model_boxed_array<DeviceGroupItemDto>> DeviceService::listGroups(service::middleware::RequestContext& c) {
    const auto actor = co_await DeviceAccessService::actor(c, c.userId);
    auto queryBuilder = db(c).repository<entities::DeviceGroupEntity>().query_builder("g");
    DeviceAccessService::addVisibleGroupsCtes(queryBuilder, actor);
    ruvia::db_query visible;
    visible.select(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">())).from("visible_group");
    ruvia::db_query count;
    count.select(ruvia::db_expr::count())
        .from("scoped_device", "scoped")
        .where((entities::DeviceEntity::column<"group_id">("scoped") == entities::DeviceGroupEntity::column<"id">("g")) && (ruvia::db_expr::table_column("scoped", kAccessRankColumn) > sql::integer(0)));

    queryBuilder.select({ { "id", sql::text(entities::DeviceGroupEntity::column<"id">("g").to_expr()) }, entities::DeviceGroupEntity::column<"name">("g").select(), { "parent_id", ruvia::db_expr::coalesce({ sql::text(entities::DeviceGroupEntity::column<"parent_id">("g").to_expr()), ruvia::db_expr::value("") }) }, entities::DeviceGroupEntity::column<"status">("g").select(), entities::DeviceGroupEntity::column<"sort_order">("g").select(), entities::DeviceGroupEntity::column<"remark">("g").coalesce(""), { "device_count", ruvia::db_expr::subquery(count) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::DeviceGroupEntity::column<"created_at">("g").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::DeviceGroupEntity::column<"updated_at">("g").to_expr() }) }, { "created_by", sql::text(entities::DeviceGroupEntity::column<"created_by">("g").to_expr()) } }).where(entities::DeviceGroupEntity::column<"deleted_at">("g").is_null() && entities::DeviceGroupEntity::column<"id">("g").in(visible)).order_by(entities::DeviceGroupEntity::column<"sort_order">("g").asc()).add_order_by(entities::DeviceGroupEntity::column<"id">("g").asc());
    const auto rows = co_await queryBuilder.get_many<entities::DeviceGroupDetails>();
    ruvia::model_boxed_array<DeviceGroupItemDto> result{};
    for (const auto& row : rows) {
        result.emplace_back().set<"id">(row.get<"id">()).set<"name">(row.get<"name">()).set<"parentId">(row.get<"parent_id">()).set<"status">(row.get<"status">()).set<"sortOrder">(row.get<"sort_order">()).set<"remark">(row.get<"remark">()).set<"deviceCount">(row.get<"device_count">()).set<"createdAt">(row.get<"created_at">()).set<"updatedAt">(row.get<"updated_at">()).set<"canShare">(actor.canGroupShare && (actor.superadmin || row.get<"created_by">() == actor.userId));
    }
    co_return result;
}

ruvia::task<void> DeviceService::createGroup(service::middleware::RequestContext& c, const CreateDeviceGroupBody& body) {
    co_await validateParent(c, body, std::nullopt);
    const auto id = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
    const std::string name(body.get<"name">().view());
    const std::string parentId = body.get<"parentId">() ? std::string(body.get<"parentId">()->view()) : "";
    const std::string status = body.get<"status">() ? std::string(body.get<"status">()->view()) : "enabled";
    const std::int64_t sortOrder =
        body.get<"sortOrder">() ? static_cast<std::int64_t>(*body.get<"sortOrder">()) : 0;
    const std::string remark = body.get<"remark">() ? std::string(body.get<"remark">()->view()) : "";
    co_await db(c).in_transaction([&c, &id, &name, &parentId, &status, sortOrder, &remark](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        const std::array<std::string_view, 7> insertColumns{ entities::DeviceGroupEntity::column_name<"id">(), entities::DeviceGroupEntity::column_name<"name">(), entities::DeviceGroupEntity::column_name<"parent_id">(), entities::DeviceGroupEntity::column_name<"status">(), entities::DeviceGroupEntity::column_name<"sort_order">(), entities::DeviceGroupEntity::column_name<"remark">(), entities::DeviceGroupEntity::column_name<"created_by">() };
        auto insertBuilder = transaction.repository<entities::DeviceGroupEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ sql::uuid(id), ruvia::db_expr::value(name), sql::nullableUuid(parentId), ruvia::db_expr::value(status), ruvia::db_expr::value(sortOrder), ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(remark)), ruvia::db_expr::value("")), sql::uuid(c.userId) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "device_group",
            id
        );
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> DeviceService::updateGroup(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceGroupBody& body) {
    auto currentQueryBuilder = db(c).repository<entities::DeviceGroupEntity>().query_builder();
    currentQueryBuilder.select({ { "created_by", entities::DeviceGroupEntity::column<"created_by">().to_expr().cast(ruvia::db_data_type::text) } }).where((ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
    const auto ownerId = co_await currentQueryBuilder.get_scalar<std::string>();
    if (!ownerId) {
        service::common::fail(18007, "设备分组不存在", 404);
    }
    co_await requireGroupManageOwner(c, *ownerId);
    co_await validateParent(c, body, std::string(id));

    auto updateBuilder = db(c).repository<entities::DeviceGroupEntity>().update_builder();

    bool changed = false;
    const auto assign = [&](std::string_view column, const ruvia::db_expr& value) {
        updateBuilder.set(ruvia::db_assignment{ column, value });
        changed = true;
    };
    if (body.get<"name">()) {
        assign("name", ruvia::db_expr::value(body.get<"name">()->view()));
    }
    if (body.get<"parentId">()) {
        assign("parent_id", sql::nullableUuid(body.get<"parentId">()->view()));
    }
    if (body.get<"status">()) {
        assign("status", ruvia::db_expr::value(body.get<"status">()->view()));
    }
    if (body.get<"sortOrder">()) {
        assign("sort_order", ruvia::db_expr::value(static_cast<std::int64_t>(*body.get<"sortOrder">())));
    }
    if (body.get<"remark">()) {
        assign("remark", ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(body.get<"remark">()->view())), ruvia::db_expr::value("")));
    }
    if (!changed) {
        co_return;
    }
    updateBuilder.set(entities::DeviceGroupEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id));
    (void)co_await updateBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> DeviceService::removeGroup(service::middleware::RequestContext& c, std::string_view id) {
    auto currentQueryBuilder = db(c).repository<entities::DeviceGroupEntity>().query_builder();
    currentQueryBuilder.select({ { "created_by", entities::DeviceGroupEntity::column<"created_by">().to_expr().cast(ruvia::db_data_type::text) } }).where((ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
    const auto ownerId = co_await currentQueryBuilder.get_scalar<std::string>();
    if (!ownerId) {
        service::common::fail(18007, "设备分组不存在", 404);
    }
    co_await requireGroupManageOwner(c, *ownerId);
    ruvia::db_query childGroups;
    childGroups.select(sql::integer(1))
        .from(entities::DeviceGroupEntity::table_name())
        .where((ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"parent_id">()) == sql::uuid(id)) && ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
    ruvia::db_query childDevices;
    childDevices.select(sql::integer(1))
        .from(entities::DeviceEntity::table_name())
        .where((ruvia::db_expr::column(entities::DeviceEntity::column_name<"group_id">()) == sql::uuid(id)) && ruvia::db_expr::column(entities::DeviceEntity::column_name<"deleted_at">()).is_null());
    auto usedBuilder = db(c).repository<entities::DeviceGroupEntity>().query_builder();
    usedBuilder.from_nothing().select({ { "used", ruvia::db_predicate::exists(childGroups) || ruvia::db_predicate::exists(childDevices) } });
    if ((co_await usedBuilder.get_scalar<bool>()).value()) {
        service::common::fail(18009, "请先移除子分组和设备", 409);
    }
    auto removeQueryBuilder = db(c).repository<entities::DeviceGroupEntity>().update_builder();
    removeQueryBuilder.set(entities::DeviceGroupEntity::column<"deleted_at">().set_now()).set(entities::DeviceGroupEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id));
    (void)co_await removeQueryBuilder.execute();
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::db_expr DeviceService::columnarPointJson(std::string_view alias) {
    using Data = entities::DeviceDataEntity;
    const auto col = [alias]<ruvia::fixed_string Name>() {
        return ruvia::db_expr::table_column(alias, Data::column_name<Name>());
    };
    const auto valueType = col.template operator()<"value_type">();
    const auto boolValue = ruvia::db_expr::case_when(
        { { col.template operator()<"value_bool">() == sql::boolean(true), ruvia::db_expr::call("to_jsonb", { sql::integer(1) }) },
          { col.template operator()<"value_bool">() == sql::boolean(false), ruvia::db_expr::call("to_jsonb", { sql::integer(0) }) } },
        (ruvia::db_expr::value("null")).cast(ruvia::db_data_type::jsonb)
    );
    const auto numberValue = ruvia::db_expr::case_when(
        { { col.template operator()<"value_int">().is_not_null(), ruvia::db_expr::call("to_jsonb", { col.template operator()<"value_int">() }) },
          { col.template operator()<"value_text">().is_not_null(), (col.template operator()<"value_text">()).cast(ruvia::db_data_type::jsonb) } },
        ruvia::db_expr::call("to_jsonb", { col.template operator()<"value_double">() })
    );
    const auto jsonValue = ruvia::db_expr::coalesce(
        { (col.template operator()<"value_text">()).cast(ruvia::db_data_type::jsonb),
          (ruvia::db_expr::value("null")).cast(ruvia::db_data_type::jsonb) }
    );
    return ruvia::db_expr::case_when(
        { { valueType == sql::text("boolean"), boolValue },
          { valueType == sql::text("number"), numberValue },
          { valueType == sql::text("null"), (ruvia::db_expr::value("null")).cast(ruvia::db_data_type::jsonb) },
          { valueType == sql::text("json"), jsonValue } },
        ruvia::db_expr::call("to_jsonb", { col.template operator()<"value_text">() })
    );
}

// ===== DeviceShareService =====

ruvia::task<ruvia::model_boxed_array<DeviceShareItemDto>> DeviceShareService::list(service::middleware::RequestContext& c, std::string_view deviceId) {
    (void)co_await DeviceAccessService::require(c, deviceId, DeviceAccessLevel::owner, c.userId);
    ruvia::db_query currentDevice;
    currentDevice.select(ruvia::db_expr::column(entities::DeviceEntity::column_name<"group_id">()))
        .from(entities::DeviceEntity::table_name())
        .where(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId));
    ruvia::db_query ancestor;
    ruvia::db_query ancestorRecursive;
    ancestor.select({ entities::DeviceGroupEntity::column<"id">("device_group").to_expr(), entities::DeviceGroupEntity::column<"parent_id">("device_group").to_expr(), entities::DeviceGroupEntity::column<"name">("device_group").to_expr() })
        .from(entities::DeviceGroupEntity::table_name(), "device_group")
        .join(ruvia::db_join_type::inner, "current_device", "current_device", entities::DeviceEntity::column<"group_id">("current_device") == entities::DeviceGroupEntity::column<"id">("device_group"))
        .where(entities::DeviceGroupEntity::column<"deleted_at">("device_group").is_null());
    ancestorRecursive
        .select({ entities::DeviceGroupEntity::column<"id">("parent").to_expr(), entities::DeviceGroupEntity::column<"parent_id">("parent").to_expr(), entities::DeviceGroupEntity::column<"name">("parent").to_expr() })
        .from(entities::DeviceGroupEntity::table_name(), "parent")
        .join(ruvia::db_join_type::inner, "ancestor_group", "child", entities::DeviceGroupEntity::column<"parent_id">("child") == entities::DeviceGroupEntity::column<"id">("parent"))
        .where(entities::DeviceGroupEntity::column<"deleted_at">("parent").is_null());
    ancestor.combine(ruvia::db_set_operation::union_all, ancestorRecursive);

    using Grant = service::auth::entities::ResourceGrantEntity;
    using Group = entities::DeviceGroupEntity;
    using User = service::user::entities::UserEntity;
    using Dept = service::dept::entities::DeptEntity;

    const auto notManageSelf = ruvia::db_expr(ruvia::pg_column<Grant, "actions">("access_grant").json_has_key("manage")).is_false();
    const auto notInheritedManage = ruvia::db_expr(ruvia::pg_column<Grant, "actions">("group_access").json_has_key("manage")).is_false();

    ruvia::db_query direct;
    const ruvia::db_expr directIsUser = Grant::column<"subject_type">("access_grant").to_expr() == "user";
    const auto directSubjectType = ruvia::db_expr::case_when({ { directIsUser, sql::text("user") } }, sql::text("department"));
    const auto directName = ruvia::db_expr::case_when(
        { { directIsUser, ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(User::column<"nickname">("target_user").to_expr(), ruvia::db_expr::value("")), User::column<"username">("target_user").to_expr(), ruvia::db_expr::value("已删除用户") }) } },
        ruvia::db_expr::coalesce({ Dept::column<"name">("target_department").to_expr(), ruvia::db_expr::value("已删除部门") })
    );
    direct
        .select({ sql::text(Grant::column<"id">("access_grant").to_expr()), directSubjectType, sql::text(Grant::column<"subject_id">("access_grant").to_expr()), directName, shareLevelExpr("access_grant"), sql::text("device"), sql::text(""), sql::text(""), sql::boolean(false), ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"created_at">("access_grant").to_expr() }), ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"updated_at">("access_grant").to_expr() }) })
        .from(Grant::table_name(), "access_grant")
        .join(ruvia::db_join_type::left, User::table_name(), "target_user", directIsUser.is_true() && (User::column<"id">("target_user") == Grant::column<"subject_id">("access_grant")))
        .join(ruvia::db_join_type::left, Dept::table_name(), "target_department", (!directIsUser.is_true()) && (Dept::column<"id">("target_department") == Grant::column<"subject_id">("access_grant")))
        .where(Grant::column<"resource_type">("access_grant") == "device")
        .and_where(Grant::column<"resource_id">("access_grant").to_expr() == ruvia::db_expr::value(deviceId))
        .and_where(notManageSelf);

    ruvia::db_query inherited;
    const ruvia::db_expr inheritedIsUser = Grant::column<"subject_type">("group_access").to_expr() == "user";
    const auto inheritedSubjectType = ruvia::db_expr::case_when({ { inheritedIsUser, sql::text("user") } }, sql::text("department"));
    const auto inheritedName = ruvia::db_expr::case_when(
        { { inheritedIsUser, ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(User::column<"nickname">("inherited_user").to_expr(), ruvia::db_expr::value("")), User::column<"username">("inherited_user").to_expr(), ruvia::db_expr::value("已删除用户") }) } },
        ruvia::db_expr::coalesce({ Dept::column<"name">("inherited_department").to_expr(), ruvia::db_expr::value("已删除部门") })
    );
    inherited
        .select({ sql::text(Grant::column<"id">("group_access").to_expr()), inheritedSubjectType, sql::text(Grant::column<"subject_id">("group_access").to_expr()), inheritedName, shareLevelExpr("group_access"), sql::text("group"), sql::text(Group::column<"id">("ancestor").to_expr()), Group::column<"name">("ancestor").to_expr(), sql::boolean(true), ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"created_at">("group_access").to_expr() }), ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"updated_at">("group_access").to_expr() }) })
        .from(Grant::table_name(), "group_access")
        .join(ruvia::db_join_type::inner, "ancestor_group", "ancestor", sql::text(Group::column<"id">("ancestor").to_expr()) == Grant::column<"resource_id">("group_access").to_expr())
        .join(ruvia::db_join_type::left, User::table_name(), "inherited_user", inheritedIsUser.is_true() && (User::column<"id">("inherited_user") == Grant::column<"subject_id">("group_access")))
        .join(ruvia::db_join_type::left, Dept::table_name(), "inherited_department", (!inheritedIsUser.is_true()) && (Dept::column<"id">("inherited_department") == Grant::column<"subject_id">("group_access")))
        .where(Grant::column<"resource_type">("group_access") == "device_group")
        .and_where(notInheritedManage);
    direct.combine(ruvia::db_set_operation::union_all, inherited);
    auto queryBuilder = db(c).repository<Grant>().query_builder("device_share");

    const std::array<ruvia::borrowed_text, 3> sourceColumns8{ { "id", "parent_id", "name" } };
    const std::array<ruvia::borrowed_text, 11> sourceColumns9{ { "id", "subject_type", "subject_id", "subject_name", "access_level", "source_type", "source_group_id", "source_group_name", "inherited", "created_at", "updated_at" } };
    queryBuilder.with("current_device", currentDevice).with("ancestor_group", ancestor, { .recursive_ = true, .columns_ = sourceColumns8 }).with("device_share", direct, { .columns_ = sourceColumns9 });
    queryBuilder.select({ { "id", ruvia::db_expr::table_column("device_share", "id") }, { "subject_type", ruvia::db_expr::table_column("device_share", "subject_type") }, { "subject_id", ruvia::db_expr::table_column("device_share", "subject_id") }, { "subject_name", ruvia::db_expr::table_column("device_share", "subject_name") }, { "access_level", ruvia::db_expr::table_column("device_share", "access_level") }, { "source_type", ruvia::db_expr::table_column("device_share", "source_type") }, { "source_group_id", ruvia::db_expr::table_column("device_share", "source_group_id") }, { "source_group_name", ruvia::db_expr::table_column("device_share", "source_group_name") }, { "inherited", ruvia::db_expr::table_column("device_share", "inherited") }, { "created_at", ruvia::db_expr::table_column("device_share", "created_at") }, { "updated_at", ruvia::db_expr::table_column("device_share", "updated_at") } }).from_cte("device_share").order_by(ruvia::db_expr::table_column("device_share", kSubjectTypeColumn)).add_order_by(ruvia::db_expr::table_column("device_share", kSubjectNameColumn)).add_order_by(ruvia::db_expr::table_column("device_share", kInheritedColumn)).add_order_by(ruvia::db_expr::table_column("device_share", "id"));
    co_return shareItems(co_await queryBuilder.get_many<entities::DeviceShare>());
}

ruvia::task<ruvia::model_boxed_array<DeviceShareTargetDto>> DeviceShareService::targets(service::middleware::RequestContext& c, std::string_view deviceId) {
    (void)co_await DeviceAccessService::require(c, deviceId, DeviceAccessLevel::owner, c.userId);
    ruvia::db_query owner;
    owner.select(ruvia::db_expr::column(entities::DeviceEntity::column_name<"created_by">()))
        .from(entities::DeviceEntity::table_name())
        .where(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId))
        .limit(1);
    co_return co_await loadShareTargets(c, owner);
}

ruvia::task<void> DeviceShareService::replace(service::middleware::RequestContext& c, std::string_view deviceId, const ReplaceDeviceSharesBody& body) {
    auto decision =
        co_await DeviceAccessService::require(c, deviceId, DeviceAccessLevel::owner, c.userId);
    auto shares = normalizeShares(body);

    co_await db(c).in_transaction([&c, deviceId, &decision, &shares](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto deviceQueryBuilder = transaction.repository<entities::DeviceEntity>().query_builder();
        deviceQueryBuilder.select({ { "created_by", sql::text(ruvia::db_expr::column(entities::DeviceEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId)) && ruvia::db_expr::column(entities::DeviceEntity::column_name<"deleted_at">()).is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
        const auto ownerId = co_await deviceQueryBuilder.get_scalar<std::string>();
        if (!ownerId) {
            service::common::fail(18001, "设备不存在", 404);
        }
        co_await validateShareTargets(transaction, shares, *ownerId);

        using Grant = service::auth::entities::ResourceGrantEntity;
        auto removeBuilder = transaction.repository<Grant>().delete_builder();
        removeBuilder.where(Grant::column<"resource_type">() == "device")
            .and_where(Grant::column<"resource_id">() == deviceId)
            .and_where(ruvia::db_expr(ruvia::pg_column<Grant, "actions">().json_has_key("manage")).is_false());
        (void)co_await removeBuilder.execute();
        for (const auto& share : shares) {
            const std::string subjectType = share.subjectType == "user" ? "user" : "dept";
            const std::string actionsJson =
                share.accessLevel == "operate" ? R"(["read","control"])" : R"(["read"])";
            const auto grantId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
            const std::array<std::string_view, 7> insertColumns{ Grant::column_name<"id">(), Grant::column_name<"subject_type">(), Grant::column_name<"subject_id">(), Grant::column_name<"resource_type">(), Grant::column_name<"resource_id">(), Grant::column_name<"actions">(), Grant::column_name<"created_by">() };
            auto insertBuilder = transaction.repository<Grant>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ sql::uuid(grantId), ruvia::db_expr::value(subjectType), sql::uuid(share.subjectId), ruvia::db_expr::value("device"), ruvia::db_expr::value(deviceId), ruvia::db_expr::value(actionsJson).cast(ruvia::db_data_type::jsonb), sql::uuid(decision.actor.userId) });
            const std::array<ruvia::borrowed_text, 4> conflictCols{ { "subject_type", "subject_id", "resource_type", "resource_id" } };
            const std::array<ruvia::db_assignment, 2> updateCols{ {
                Grant::column<"actions">().set(ruvia::db_expr::value(actionsJson).cast(ruvia::db_data_type::jsonb)),
                Grant::column<"updated_at">().set_now(),
            } };
            insertBuilder.insert_from(insertColumns, insertValues.query())
                .on_conflict({ .conflict_target_ = conflictCols, .update_set_ = updateCols });
            (void)co_await insertBuilder.execute();
        }
        const auto auditId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
        const auto shareCount = static_cast<std::int64_t>(shares.size());
        const std::array<std::string_view, 7> auditColumns{ entities::SecurityAuditLogEntity::column_name<"id">(), entities::SecurityAuditLogEntity::column_name<"actor_user_id">(), entities::SecurityAuditLogEntity::column_name<"action">(), entities::SecurityAuditLogEntity::column_name<"resource_type">(), entities::SecurityAuditLogEntity::column_name<"resource_id">(), entities::SecurityAuditLogEntity::column_name<"outcome">(), entities::SecurityAuditLogEntity::column_name<"details">() };
        auto auditBuilder = transaction.repository<entities::SecurityAuditLogEntity>().insert_builder();
        ruvia::db_values_builder auditValues(auditColumns);
        auditValues.row({ sql::uuid(auditId), sql::uuid(decision.actor.userId), ruvia::db_expr::value("device.share.replace"), ruvia::db_expr::value("device"), sql::uuid(deviceId), ruvia::db_expr::value("success"), ruvia::pg_expr::jsonb_build_object({ sql::text("share_count"), ruvia::db_expr::value(shareCount).cast(ruvia::db_data_type::integer) }) });
        auditBuilder.insert_from(auditColumns, auditValues.query());
        (void)co_await auditBuilder.execute();
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<ruvia::model_boxed_array<DeviceShareItemDto>> DeviceShareService::listGroup(service::middleware::RequestContext& c, std::string_view groupId) {
    (void)co_await DeviceAccessService::requireGroupOwner(c, groupId, c.userId);
    using Grant = service::auth::entities::ResourceGrantEntity;
    using Group = entities::DeviceGroupEntity;
    using User = service::user::entities::UserEntity;
    using Dept = service::dept::entities::DeptEntity;

    const ruvia::db_expr isUser = Grant::column<"subject_type">("access_grant").to_expr() == "user";
    const auto subjectType = ruvia::db_expr::case_when({ { isUser, sql::text("user") } }, sql::text("department"));
    const auto subjectName = ruvia::db_expr::case_when({ { isUser, ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(User::column<"nickname">("target_user").to_expr(), ruvia::db_expr::value("")), User::column<"username">("target_user").to_expr(), ruvia::db_expr::value("已删除用户") }) } }, ruvia::db_expr::coalesce({ Dept::column<"name">("target_department").to_expr(), ruvia::db_expr::value("已删除部门") }));
    const auto accessLevelExpr = shareLevelExpr("access_grant");
    auto queryBuilder = db(c).repository<Grant>().query_builder("access_grant");
    queryBuilder.select({ { "id", sql::text(Grant::column<"id">("access_grant").to_expr()) }, { "subject_type", subjectType }, { "subject_id", sql::text(Grant::column<"subject_id">("access_grant").to_expr()) }, { "subject_name", subjectName }, { "access_level", accessLevelExpr }, { "source_type", sql::text("group") }, { "source_group_id", sql::text(Group::column<"id">("target_group").to_expr()) }, Group::column<"name">("target_group").as("source_group_name"), { "inherited", sql::boolean(false) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"created_at">("access_grant").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"updated_at">("access_grant").to_expr() }) } })
        .join<Group>(ruvia::db_join_type::inner, "target_group", sql::text(Group::column<"id">("target_group").to_expr()) == Grant::column<"resource_id">("access_grant").to_expr())
        .join<User>(ruvia::db_join_type::left, "target_user", isUser.is_true() && (User::column<"id">("target_user") == Grant::column<"subject_id">("access_grant")))
        .join<Dept>(ruvia::db_join_type::left, "target_department", (!isUser.is_true()) && (Dept::column<"id">("target_department") == Grant::column<"subject_id">("access_grant")))
        .where(Grant::column<"resource_type">("access_grant") == "device_group")
        .and_where(Grant::column<"resource_id">("access_grant").to_expr() == ruvia::db_expr::value(groupId))
        .and_where(ruvia::db_expr(ruvia::pg_column<Grant, "actions">("access_grant").json_has_key("manage")).is_false())
        .order_by(subjectType)
        .add_order_by(subjectName)
        .add_order_by(Grant::column<"id">("access_grant").asc());
    co_return shareItems(co_await queryBuilder.get_many<entities::DeviceShare>());
}

ruvia::task<ruvia::model_boxed_array<DeviceShareTargetDto>> DeviceShareService::groupTargets(service::middleware::RequestContext& c, std::string_view groupId) {
    (void)co_await DeviceAccessService::requireGroupOwner(c, groupId, c.userId);
    ruvia::db_query owner;
    owner.select(ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"created_by">()))
        .from(entities::DeviceGroupEntity::table_name())
        .where(ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(groupId))
        .limit(1);
    co_return co_await loadShareTargets(c, owner);
}

ruvia::task<void> DeviceShareService::replaceGroup(service::middleware::RequestContext& c, std::string_view groupId, const ReplaceDeviceSharesBody& body) {
    auto actor = co_await DeviceAccessService::requireGroupOwner(c, groupId, c.userId);
    auto shares = normalizeShares(body);
    co_await db(c).in_transaction([&c, groupId, &actor, &shares](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        auto groupQueryBuilder = transaction.repository<entities::DeviceGroupEntity>().query_builder();
        groupQueryBuilder.select({ { "created_by", sql::text(ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(groupId)) && ruvia::db_expr::column(entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
        const auto ownerId = co_await groupQueryBuilder.get_scalar<std::string>();
        if (!ownerId) {
            service::common::fail(18007, "设备分组不存在", 404);
        }
        co_await validateShareTargets(transaction, shares, *ownerId);

        using Grant = service::auth::entities::ResourceGrantEntity;
        auto removeBuilder = transaction.repository<Grant>().delete_builder();
        removeBuilder.where(Grant::column<"resource_type">() == "device_group")
            .and_where(Grant::column<"resource_id">() == groupId)
            .and_where(ruvia::db_expr(ruvia::pg_column<Grant, "actions">().json_has_key("manage")).is_false());
        (void)co_await removeBuilder.execute();
        for (const auto& share : shares) {
            const std::string subjectType = share.subjectType == "user" ? "user" : "dept";
            const std::string actionsJson =
                share.accessLevel == "operate" ? R"(["read","control"])" : R"(["read"])";
            const auto grantId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
            const std::array<std::string_view, 7> insertColumns{ Grant::column_name<"id">(), Grant::column_name<"subject_type">(), Grant::column_name<"subject_id">(), Grant::column_name<"resource_type">(), Grant::column_name<"resource_id">(), Grant::column_name<"actions">(), Grant::column_name<"created_by">() };
            auto insertBuilder = transaction.repository<Grant>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ sql::uuid(grantId), ruvia::db_expr::value(subjectType), sql::uuid(share.subjectId), ruvia::db_expr::value("device_group"), ruvia::db_expr::value(groupId), ruvia::db_expr::value(actionsJson).cast(ruvia::db_data_type::jsonb), sql::uuid(actor.userId) });
            const std::array<ruvia::borrowed_text, 4> conflictCols{ { "subject_type", "subject_id", "resource_type", "resource_id" } };
            const std::array<ruvia::db_assignment, 2> updateCols{ {
                Grant::column<"actions">().set(ruvia::db_expr::value(actionsJson).cast(ruvia::db_data_type::jsonb)),
                Grant::column<"updated_at">().set_now(),
            } };
            insertBuilder.insert_from(insertColumns, insertValues.query())
                .on_conflict({ .conflict_target_ = conflictCols, .update_set_ = updateCols });
            (void)co_await insertBuilder.execute();
        }
        const auto auditId = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
        const auto shareCount = static_cast<std::int64_t>(shares.size());
        const std::array<std::string_view, 7> auditColumns{ entities::SecurityAuditLogEntity::column_name<"id">(), entities::SecurityAuditLogEntity::column_name<"actor_user_id">(), entities::SecurityAuditLogEntity::column_name<"action">(), entities::SecurityAuditLogEntity::column_name<"resource_type">(), entities::SecurityAuditLogEntity::column_name<"resource_id">(), entities::SecurityAuditLogEntity::column_name<"outcome">(), entities::SecurityAuditLogEntity::column_name<"details">() };
        auto auditBuilder = transaction.repository<entities::SecurityAuditLogEntity>().insert_builder();
        ruvia::db_values_builder auditValues(auditColumns);
        auditValues.row({ sql::uuid(auditId), sql::uuid(actor.userId), ruvia::db_expr::value("device_group.share.replace"), ruvia::db_expr::value("device_group"), sql::uuid(groupId), ruvia::db_expr::value("success"), ruvia::pg_expr::jsonb_build_object({ sql::text("share_count"), ruvia::db_expr::value(shareCount).cast(ruvia::db_data_type::integer) }) });
        auditBuilder.insert_from(auditColumns, auditValues.query());
        (void)co_await auditBuilder.execute();
    });
    co_await service::system::OutboxService::notifyCommitted(c);
}

} // namespace service::device
