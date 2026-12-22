#include "service/modules/device/device.service.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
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

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/edge/edge.port.h"
#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/common/packet_log/packet_log.message.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/port.h"
#include "service/modules/debug/debug.service.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/external_io/external_io.service.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.service.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/protocol/protocol.service.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/json.h"
#include "service/utils/log.h"
#include "service/utils/uuid.h"

namespace service::device {

namespace {

namespace sql = service::common::database;

constexpr std::string_view kNilUuid = "00000000-0000-0000-0000-000000000000";

std::string str(const ruvia::model_string& value) {
    return std::string(value.view());
}

std::string str(const std::optional<ruvia::model_string>& value) {
    return value ? std::string(value->view()) : std::string{};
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

ruvia::task<void> requireEdgeDerivedFunctions(const common::DerivedPointPort& rules, ruvia::db_transaction& transaction, std::string_view id) {
    if (const auto gap = co_await service::protocol::ProtocolService::deviceEdgeDerivedGap(rules, transaction, id)) {
        service::common::fail(18002, gap->message, 400);
    }
}

ruvia::task<entities::DeviceConnection> currentConnection(ruvia::db_transaction& transaction, std::string_view id) {
    using Device = entities::DeviceEntity;
    using Link = service::link::entities::LinkEntity;
    auto query = transaction.repository<Device>().query_builder("d");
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

// 扁平字段（必填/长度/枚举/范围/UUID/timezone）由声明式校验器保证；
// 此处只做跨字段、依赖 DB 与协议相关的校验（保留 18002/18003 域码）。
template <typename Body>
ruvia::task<void> validate(service::middleware::RequestContext& c, ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const Body& body, bool required, std::string_view currentConfigId = {}) {
    if (const auto& parameters = body.template get<"parameters">(); parameters) {
        if (parameters->view().size() > 262144) {
            service::common::fail(18002, "固有属性最多 256 KiB", 400);
        }
        std::set<std::string, std::less<>> names;
        const bool valid = parameters->for_each_field([&](std::string_view name, const ruvia::json_value&) {
            return service::protocol::isValidDeviceParameterName(name) && names.emplace(name).second && names.size() <= 256;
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
        const service::protocol::DeviceParameterConfiguration definition = std::move(ruvia::parse_json<service::protocol::DeviceParameterConfiguration>(relation->template get<"config">())).value();

        if (const auto& fields = definition.get<"parameters">(); fields) {
            for (const auto& field : *fields) {
                const auto name = field.get<"name">().view();
                const auto value = values->template get<ruvia::json_value>(name).take_value();
                if (value && !service::protocol::deviceParameterValueMatches(field.get<"dataType">().view(), *value)) {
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
            service::protocol::ProtocolService::validateMqttDeviceValues(common::requirePort<common::MqttReportPort>(c, "MQTT report port is not registered"), config, values);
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

} // namespace

const DeviceCommandPort& deviceCommandPort(service::middleware::RequestContext& c) {
    const auto& port = c.worker_state<DeviceCommandPort>();
    if (port.statuses == nullptr || port.fillOperations == nullptr) {
        service::common::fail(service::common::kServerErrorCode, "设备命令能力未装配", 500);
    }
    return port;
}

ruvia::task<void> DeviceService::touchDebug(ruvia::redis_executor redis, std::string_view id) {
    return service::debug::extendLease(std::move(redis), message::packet_log::leaseKey("device", id));
}

ruvia::task<void> DeviceService::create(service::middleware::RequestContext& c, const CreateDeviceBody& input) {
    const std::string deviceCode(input.get<"deviceCode">().view());
    const auto [id, snapshotEvent] = co_await db(c).in_transaction([&c, &input, &deviceCode](ruvia::db_transaction& transaction) -> ruvia::task<std::pair<std::string, std::string>> {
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

        co_await validate(c, transaction, resolvedLinkId, body, true);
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
        const auto& derivedRules = common::requirePort<common::DerivedPointPort>(c, "Derived point port is not registered");
        if (channel->get<"protocol">() == "ExternalIO") {
            DeviceExternalIoBody io{};
            io.set<"protocolConfigId">(protocolConfigId);
            validateStandaloneIo(body, protocolConfigId);
            co_await saveExternalIo(derivedRules, transaction, id, linkId, protocolConfigId, io);
        } else if (body.get<"externalIo">()) {
            co_await saveExternalIo(derivedRules, transaction, id, linkId, protocolConfigId, *body.get<"externalIo">());
        }
        co_await requireEdgeDerivedFunctions(derivedRules, transaction, id);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "device",
            id
        );
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "created", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        auto eventId = co_await service::common::stageEdgeSnapshot(c, transaction, edgeNodeId, c.userId);
        co_return std::pair{ std::move(id), std::move(eventId) };
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
            .initializeDevice(service::common::connectionContext(c), id, deviceCode);
    } catch (const std::exception& error) {
        // PostgreSQL is authoritative; startup hydration or the first report repairs Redis.
        LOG_WARN << "device telemetry initialize failed: device=" << id << " error=" << error.what();
    }
    if (!snapshotEvent.empty()) {
        (void)co_await service::common::queueEdgeSnapshot(c, snapshotEvent);
    }
}

ruvia::task<ruvia::model_boxed_array<service::debug::DebugAcquisitionDto>> DeviceService::debugPackets(service::middleware::RequestContext& c, std::string_view id) {
    (void)co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner, c.userId);
    co_await touchDebug(redis(c), id);
    co_return co_await service::debug::packets(redis(c), message::packet_log::deviceIndexKey(id));
}

ruvia::task<void> DeviceService::setDebug(service::middleware::RequestContext& c, std::string_view id, bool enabled) {
    (void)co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner, c.userId);
    const auto snapshot = co_await db(c).in_transaction([&c, id, enabled](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        using Link = service::link::entities::LinkEntity;
        using Device = entities::DeviceEntity;
        auto target = transaction.repository<Device>().query_builder("d");
        target.select({ Device::column<"debug_enabled">("d").select(), Link::column<"edge_node_id">("l").coalesce_text() })
            .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
            .where(Device::column<"id">("d") == id && Device::column<"deleted_at">("d").is_null())
            .lock({ .mode_ = ruvia::db_row_lock::update });
        const auto current = co_await target.get_first<entities::DebugState>();
        if (!current) {
            service::common::fail(18001, "设备不存在", 404);
        }
        const bool changed = current->get<"debug_enabled">() != enabled;
        if (changed || enabled) {
            auto update = transaction.repository<Device>().update_builder();
            update.set(Device::column<"debug_enabled">().set(enabled)).where(sql::activeId<Device>(id));
            if (changed) {
                update.set(Device::column<"updated_at">().set_now());
            }
            (void)co_await update.execute();
        }
        if (!changed) {
            co_return std::string{};
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        const auto& node = current->get<"edge_node_id">();
        if (node.empty()) {
            co_return std::string{};
        }
        co_return co_await common::stageEdgeSnapshot(c, transaction, node, c.userId);
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    co_await service::debug::setLease(redis(c), message::packet_log::leaseKey("device", id), enabled);
    if (!snapshot.empty()) {
        (void)co_await common::queueEdgeSnapshot(c, snapshot);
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

ruvia::task<void> DeviceService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceBody& input) {
    const auto& body = input;
    (void)co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner, c.userId);
    const auto events = co_await db(c).in_transaction([&c, id, &body](ruvia::db_transaction& transaction) -> ruvia::task<std::array<std::string, 2>> {
        std::string resolvedLinkId = str(body.get<"linkId">());
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        const auto current = co_await currentConnection(transaction, id);
        const auto& currentEdgeNodeId = current.get<"edge_node_id">();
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
        co_await validate(c, transaction, targetLinkId, body, false, currentProtocolConfigId);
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
        auto externalIo = co_await loadExternalIo(transaction.repository<entities::ExternalIoSourceEntity>(), id);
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
        if (ioChanged) {
            const auto& derivedRules = common::requirePort<common::DerivedPointPort>(c, "Derived point port is not registered");
            if (ioConfiguration) {
                co_await saveExternalIo(derivedRules, transaction, id, targetLinkId, targetProtocolConfigId, *ioConfiguration);
            }
            co_await requireEdgeDerivedFunctions(derivedRules, transaction, id);
        }
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "updated", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        if (connectionChanged && currentExecution == "edge") {
            co_await service::link::LinkService::retireUnusedDeviceEndpoint(c, transaction, currentLinkId);
        }
        std::array<std::string, 2> snapshots;
        snapshots[0] = co_await service::common::stageEdgeSnapshot(c, transaction, currentEdgeNodeId, c.userId);
        if (targetEdgeNodeId != currentEdgeNodeId) {
            snapshots[1] = co_await service::common::stageEdgeSnapshot(c, transaction, targetEdgeNodeId, c.userId);
        }
        co_return snapshots;
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
            .projectDevice(service::common::connectionContext(c), id);
    } catch (const std::exception& error) {
        // PostgreSQL remains authoritative; startup hydration repairs Redis read models.
        LOG_WARN << "device telemetry project failed: device=" << id << " error=" << error.what();
    }
    for (const auto& eventId : events) {
        if (!eventId.empty()) {
            (void)co_await service::common::queueEdgeSnapshot(c, eventId);
        }
    }
}

ruvia::task<void> DeviceService::remove(service::middleware::RequestContext& c, std::string_view id) {
    (void)co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner, c.userId);
    const auto snapshotEvent = co_await db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
        const auto current = co_await currentConnection(transaction, id);
        const auto& edgeNodeId = current.get<"edge_node_id">();
        co_await lockConnectionNodes(transaction, edgeNodeId, {});
        auto removeQueryBuilder = transaction.repository<entities::DeviceEntity>().update_builder();
        removeQueryBuilder.set(entities::DeviceEntity::column<"deleted_at">().set_now()).set(entities::DeviceEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(id));
        (void)co_await removeQueryBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "deleted", id, service::utils::nextUuid(c.worker_state<service::common::UuidV7State>()));
        if (!edgeNodeId.empty()) {
            co_await service::link::LinkService::retireUnusedDeviceEndpoint(c, transaction, current.get<"link_id">());
        }
        co_return co_await service::common::stageEdgeSnapshot(c, transaction, edgeNodeId, c.userId);
    });
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
            .eraseDevice(service::common::connectionContext(c), id);
    } catch (const std::exception& error) {
        // The next startup hydration removes stale Redis state for deleted devices.
        LOG_WARN << "device telemetry erase failed: device=" << id << " error=" << error.what();
    }
    if (!snapshotEvent.empty()) {
        (void)co_await service::common::queueEdgeSnapshot(c, snapshotEvent);
    }
}

} // namespace service::device
