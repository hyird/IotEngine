#include <algorithm>
#include <cctype>
#include <cstdint>
#include <functional>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/json_builder.h>
#include <ruvia/model_json.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/telemetry/defaults.h"
#include "service/common/worker/port.h"
#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/entities/protocol.entity.h"
#include "service/modules/device/device_validation.internal.h"
#include "service/modules/protocol/derived/derived.service.h"
#include "service/modules/protocol/mqtt/mqtt.service.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::device::detail {

namespace {

namespace sql = service::common::database;

std::string str(const ruvia::model_string& value) {
    return std::string(value.view());
}

std::string str(const std::optional<ruvia::model_string>& value) {
    return value ? std::string(value->view()) : std::string{};
}

DevicePacketBody storedPacket(const std::optional<DevicePacketBody>& packet = std::nullopt) {
    auto stored = packet ? packet->clone() : DevicePacketBody{};
    if (!stored.get<"mode">()) {
        stored.set<"mode">("OFF");
    }
    return stored;
}

template <typename Body>
std::string buildProtocolParametersJson(const Body& body, bool edge) {
    constexpr bool creating = std::is_same_v<Body, CreateDeviceBody>;
    auto params = ruvia::mutable_json::object();
    if (const auto& code = body.template optional<"deviceCode">()) {
        params.set("device_code", code->view());
    }
    if (const auto& target = body.template get<"targetId">(); target && (!creating || !target->view().empty())) {
        params.set("target_id", target->view());
    }
    if (const auto timeout = body.template get<"onlineTimeout">(); creating || timeout) {
        params.set("online_timeout", static_cast<std::int64_t>(timeout.value_or(300)));
    }
    if (const auto remote = body.template get<"remoteControl">(); creating || remote) {
        params.set("remote_control", remote.value_or(true));
    }
    if (const auto& mode = body.template get<"modbusMode">()) {
        params.set("modbus_mode", mode->view());
    }
    if (const auto slave = body.template get<"slaveId">()) {
        params.set("slave_id", static_cast<std::int64_t>(*slave));
    }
    if (const auto& timezone = body.template get<"timezone">(); creating || timezone) {
        params.set("timezone", timezone && (!creating || !timezone->view().empty()) ? timezone->view() : service::message::device::kDefaultTimezone);
    }
    if (const auto& heartbeat = body.template get<"heartbeat">(); creating || heartbeat) {
        params.set("heartbeat", ruvia::mutable_json(storedPacket(heartbeat)));
    }
    if (const auto& registration = body.template get<"registration">(); creating || registration) {
        params.set("registration", ruvia::mutable_json(edge ? storedPacket() : storedPacket(registration)));
    }
    if (const auto& parameters = body.template get<"parameters">()) {
        params.set("parameters", ruvia::mutable_json(*parameters));
    } else if constexpr (creating) {
        params.set("parameters", ruvia::mutable_json::object());
    }
    if constexpr (creating) {
        if (const auto sort = body.template get<"sortOrder">()) {
            params.set("sort_order", static_cast<std::int64_t>(*sort));
        }
    }
    return params.to_json_string();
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

auto linkProtocolQuery(ruvia::db_transaction& transaction, std::string_view linkId, std::string_view configId) {
    using Link = service::entities::LinkEntity;
    using Model = service::entities::ProtocolConfigEntity;
    auto query = transaction.repository<Link>().query_builder("l");
    query.join_using<Model>(ruvia::db_join_type::inner, "p", { Link::column_name<"protocol">() })
        .where(Link::column<"id">("l") == linkId && Model::column<"id">("p") == configId && Link::column<"deleted_at">("l").is_null() && Model::column<"deleted_at">("p").is_null());
    return query;
}

// 扁平字段（必填/长度/枚举/范围/UUID/timezone）由声明式校验器保证；
// 此处只做跨字段、依赖 DB 与协议相关的校验（保留 18002/18003 域码）。
template <typename Body>
ruvia::task<service::common::Result<void>> validateImpl(service::middleware::RequestContext& c, ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const Body& body, bool required, std::string_view currentConfigId = {}) {
    if (const auto& parameters = body.template get<"parameters">(); parameters) {
        if (parameters->view().size() > 262144) {
            co_return service::common::err(18002, "固有属性最多 256 KiB", 400);
        }
        std::set<std::string, std::less<>> names;
        const bool valid = parameters->for_each_field([&](std::string_view name, const ruvia::json_value&) {
            return service::protocol::isValidDeviceParameterName(name) && names.emplace(name).second && names.size() <= 256;
        });
        if (!valid) {
            co_return service::common::err(18002, "固有属性名须为 1–100 字节且不能重复，最多 256 项", 400);
        }
    }
    if (auto valid = service::device::validatePacket(body.template get<"heartbeat">()); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    if (auto valid = service::device::validatePacket(body.template get<"registration">()); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    const auto linkId = std::string(resolvedLinkId);
    const auto requestedConfigId = str(body.template get<"protocolConfigId">());
    const auto configId = requestedConfigId.empty() ? std::string(currentConfigId) : requestedConfigId;
    if (required && linkId.empty()) {
        co_return service::common::err(18003, "请选择通道", 400);
    }
    if (required && configId.empty()) {
        co_return service::common::err(18003, "请选择设备类型", 400);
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
            co_return service::common::err(18002, "设备编码长度必须在 1 - 100 之间", 400);
        }
        for (const auto character : code->view()) {
            if (!std::isalnum(static_cast<unsigned char>(character)) && character != '-' && character != '_') {
                co_return service::common::err(18002, "设备编码只能包含字母、数字、连字符和下划线", 400);
            }
        }
    }
    if (configId.empty() || linkId.empty()) {
        co_return service::common::Result<void>{};
    }

    using Model = service::entities::ProtocolConfigEntity;
    auto relationQueryBuilder = linkProtocolQuery(transaction, linkId, configId);
    relationQueryBuilder.select({ Model::column<"protocol">("p").select(), Model::column<"config">("p").select() });
    const auto relation = co_await relationQueryBuilder.template get_first<Model>();
    if (!relation) {
        co_return service::common::err(18003, "通道或设备类型不存在，或协议不一致", 400);
    }
    const std::string& configProtocol = relation->template get<"protocol">();
    if (const auto& values = body.template get<"parameters">(); values && configProtocol != "MQTT") {
        const service::protocol::DeviceParameterConfiguration definition = std::move(ruvia::parse_json<service::protocol::DeviceParameterConfiguration>(relation->template get<"config">())).value();

        if (const auto& fields = definition.get<"parameters">(); fields) {
            for (const auto& field : *fields) {
                const auto name = field.get<"name">().view();
                const auto value = values->template get<ruvia::json_value>(name).take_value();
                if (value && !service::protocol::deviceParameterValueMatches(field.get<"dataType">().view(), *value)) {
                    co_return service::common::err(18002, "固有属性类型不匹配: " + std::string(name), 400);
                }
            }
        }
    }
    if (configProtocol == "MQTT" && (required || body.template get<"parameters">())) {
        if (!body.template get<"parameters">()) {
            co_return service::common::err(18002, "请填写设备标识固有属性", 400);
        }
        const auto mqtt = common::tryPort<common::MqttReportPort>(c, "MQTT report port is not registered");
        if (!mqtt) {
            co_return service::common::err(mqtt.error());
        }
        try {
            const auto values = std::move(ruvia::json_value::parse(body.template get<"parameters">()->view())).value();
            const auto config = std::move(ruvia::json_value::parse(relation->template get<"config">())).value();
            service::protocol::ProtocolMqttService::validateMqttDeviceValues(**mqtt, config, values);
        } catch (const std::invalid_argument& error) {
            co_return service::common::err(18002, error.what(), 400);
        }
    }
    if (configProtocol == "SL651" &&
        (packetEnabled(body.template get<"heartbeat">()) || packetEnabled(body.template get<"registration">()))) {
        co_return service::common::err(18002, "SL651 设备不支持配置注册包或心跳包", 400);
    }
    if (configProtocol == "DLT645" && code) {
        if (code->view().size() != 12 || !std::all_of(code->view().begin(), code->view().end(), [](unsigned char ch) {
                return std::isdigit(ch) != 0;
            })) {
            co_return service::common::err(18002, "DL/T645 表地址必须是 12 位数字，不足时左侧补零", 400);
        }
    }
    if (configProtocol == "SL651" && code) {
        if (code->view().size() != 10) {
            co_return service::common::err(18002, "SL651 遥测站地址必须是 10 位数字，不足时左侧补零", 400);
        }
        for (const auto character : code->view()) {
            if (!std::isdigit(static_cast<unsigned char>(character))) {
                co_return service::common::err(18002, "SL651 设备编码必须是数字遥测站地址", 400);
            }
        }
    }
    co_return service::common::Result<void>{};
}

template <typename Body>
ruvia::task<service::common::Result<void>> validateRuntimeIdentityImpl(ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const Body& body, std::optional<std::string> excludedId, bool clearTarget = false) {
    const std::string excluded = excludedId.value_or(std::string(kNilUuid));
    const std::string inLinkId = std::string(resolvedLinkId);
    const std::string inTargetId = str(body.template get<"targetId">());
    const std::string inConfigId = str(body.template get<"protocolConfigId">());
    const std::string inSlaveId =
        body.template get<"slaveId">() ? std::to_string(static_cast<std::int64_t>(*body.template get<"slaveId">())) : "";
    const auto packetJson = [](const std::optional<DevicePacketBody>& packet) {
        if (!packet) {
            return std::string{};
        }
        return packet->get<"mode">() ? ruvia::to_json(*packet) : ruvia::to_json(storedPacket(packet));
    };
    const auto inRegistration = packetJson(body.template get<"registration">());
    const auto inHeartbeat = packetJson(body.template get<"heartbeat">());
    ruvia::db_query currentDevice;
    currentDevice.select({ ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"link_id">()), ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"protocol_config_id">()), ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"protocol_params">()) })
        .from(service::entities::DeviceEntity::table_name())
        .where((ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"id">()) == sql::uuid(excluded)) && ruvia::db_expr::column(service::entities::DeviceEntity::column_name<"deleted_at">()).is_null());
    const auto currentParams = service::entities::DeviceEntity::column<"protocol_params">("current").to_expr();
    const auto candidateLink = ruvia::db_expr::coalesce({ sql::nullableUuid(inLinkId), service::entities::DeviceEntity::column<"link_id">("current").to_expr() });
    const auto candidateTarget = clearTarget || body.template get<"targetId">()
        ? sql::text(inTargetId)
        : ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(currentParams, "target_id"), ruvia::db_expr::value("") });
    const auto candidateConfig = ruvia::db_expr::coalesce({ sql::nullableUuid(inConfigId), service::entities::DeviceEntity::column<"protocol_config_id">("current").to_expr() });
    const auto inputSlave = ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inSlaveId)), ruvia::db_expr::value(""));
    const auto storedSlave = ruvia::pg_expr::json_get_text(currentParams, "slave_id");
    const auto parseSlave = [&](const ruvia::db_expr& value) {
        return ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), ruvia::db_expr(value).cast(ruvia::db_data_type::integer) } });
    };
    const auto candidateSlave = ruvia::db_expr::coalesce({ parseSlave(inputSlave), parseSlave(storedSlave), sql::integer(1) });
    static const auto disabledPacket = ruvia::to_json(storedPacket());
    const auto defaultPacket = ruvia::db_expr::value(disabledPacket).cast(ruvia::db_data_type::jsonb);
    const auto candidateRegistration = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inRegistration)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::jsonb), ruvia::pg_expr::json_get(currentParams, "registration"), defaultPacket });
    const auto candidateHeartbeat = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inHeartbeat)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::jsonb), ruvia::pg_expr::json_get(currentParams, "heartbeat"), defaultPacket });
    const auto [registrationModeExpr, registrationKeyExpr] = registrationIdentityExpr(candidateRegistration);
    const auto heartbeatModeExpr = ruvia::db_expr::call("upper", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(candidateHeartbeat, "mode"), ruvia::db_expr::value("OFF") }) });
    auto candidateBuilder = transaction.repository<service::entities::LinkEntity>().query_builder("link");
    candidateBuilder.with("current_device", currentDevice);
    ruvia::pg_query_builder(candidateBuilder).from_function(ruvia::db_expr::call("generate_series", { sql::integer(1), sql::integer(1) }), "base");
    candidateBuilder
        .select({ { "link_id", sql::text(candidateLink) }, { "mode", ruvia::pg_expr::json_get_text(service::entities::LinkEntity::column<"endpoint">("link").to_expr(), "mode") }, service::entities::ProtocolConfigEntity::column<"protocol">("protocol").select(), { "target", candidateTarget }, { "slave", candidateSlave }, { "registration_mode", registrationModeExpr }, { "registration_key", registrationKeyExpr }, { "heartbeat_mode", heartbeatModeExpr } })
        .join_cte(ruvia::db_join_type::left, "current_device", "current", sql::boolean(true).is_true())
        .template join<service::entities::LinkEntity>(ruvia::db_join_type::inner, "link", (service::entities::LinkEntity::column<"id">("link").to_expr() == candidateLink) && service::entities::LinkEntity::column<"deleted_at">("link").is_null())
        .template join<service::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "protocol", (service::entities::ProtocolConfigEntity::column<"id">("protocol").to_expr() == candidateConfig) && service::entities::ProtocolConfigEntity::column<"deleted_at">("protocol").is_null());
    const std::optional<entities::DeviceRuntimeIdentity> candidate = co_await candidateBuilder.template get_first<entities::DeviceRuntimeIdentity>();
    if (!candidate) {
        co_return service::common::Result<void>{};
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
            co_return service::common::err(18002, protocol == "SL651" ? "SL651 设备不支持配置注册包或心跳包" : "仅 TCP Server 设备支持配置注册包或心跳包", 400);
        }
    }
    if (protocol != "Modbus" && protocol != "S7" && protocol != "MC" && protocol != "FINS") {
        co_return service::common::Result<void>{};
    }

    const auto siblingParams = service::entities::DeviceEntity::column<"protocol_params">("device").to_expr();
    const auto siblingSlaveText = ruvia::pg_expr::json_get_text(siblingParams, "slave_id");
    const auto siblingSlave = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ siblingSlaveText, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), ruvia::db_expr(siblingSlaveText).cast(ruvia::db_data_type::integer) } }), sql::integer(1) });
    const auto [siblingMode, siblingKey] = registrationIdentityExpr(ruvia::pg_expr::json_get(siblingParams, "registration"));
    auto siblingsQueryBuilder = transaction.repository<service::entities::DeviceEntity>().query_builder("device");
    siblingsQueryBuilder.select({ service::entities::DeviceEntity::column<"name">("device").select(), { "slave", siblingSlave }, { "target", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(siblingParams, "target_id"), ruvia::db_expr::value("") }) }, { "registration_mode", siblingMode }, { "registration_key", siblingKey } }).template join<service::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "config", (service::entities::ProtocolConfigEntity::column<"id">("config") == service::entities::DeviceEntity::column<"protocol_config_id">("device")) && service::entities::ProtocolConfigEntity::column<"deleted_at">("config").is_null()).where((service::entities::DeviceEntity::column<"link_id">("device").to_expr() == sql::uuid(linkId)) && (service::entities::DeviceEntity::column<"id">("device").to_expr() != sql::uuid(excluded)) && service::entities::DeviceEntity::column<"deleted_at">("device").is_null() && (service::entities::ProtocolConfigEntity::column<"protocol">("config").to_expr() == ruvia::db_expr::value(protocol))).order_by(service::entities::DeviceEntity::column<"id">("device").asc());
    const ruvia::entity_rows<entities::DeviceRuntimeIdentity> siblings = co_await siblingsQueryBuilder.template get_many<entities::DeviceRuntimeIdentity>();

    // 边缘串口和单目标 TCP 连接没有 target_id，空目标也占用协议地址。
    if (linkMode == "TCP Client" || linkMode.empty()) {
        for (const auto& sibling : siblings) {
            if (sibling.get<"target">() != targetId) {
                continue;
            }
            const auto& name = sibling.get<"name">();
            if (protocol == "S7" || protocol == "MC" || protocol == "FINS") {
                co_return service::common::err(
                    18006,
                    protocol + " 同一目标地址只能关联一个设备，冲突设备: " + name,
                    409
                );
            }
            if (sibling.get<"slave">() == slaveId) {
                co_return service::common::err(
                    18006,
                    "Modbus 同一目标地址下 Slave ID 重复，冲突设备: " + name,
                    409
                );
            }
        }
        co_return service::common::Result<void>{};
    }
    if (linkMode != "TCP Server") {
        co_return service::common::Result<void>{};
    }

    if (protocol == "Modbus" && !siblings.empty()) {
        if (registrationMode == "OFF") {
            co_return service::common::err(18006, "Modbus TCP Server 链路存在多个设备时必须配置注册包", 409);
        }
        for (const auto& sibling : siblings) {
            const auto& name = sibling.get<"name">();
            if (sibling.get<"registration_mode">() == "OFF") {
                co_return service::common::err(
                    18006,
                    "Modbus TCP Server 链路存在未配置注册包的设备: " + name,
                    409
                );
            }
            if (sibling.get<"registration_key">() == registrationKey && sibling.get<"slave">() == slaveId) {
                co_return service::common::err(
                    18006,
                    "Modbus 同一链路和注册码下 Slave ID 重复，冲突设备: " + name,
                    409
                );
            }
        }
        co_return service::common::Result<void>{};
    }

    if (protocol == "S7" || protocol == "MC" || protocol == "FINS") {
        for (const auto& sibling : siblings) {
            if (sibling.get<"registration_key">() == registrationKey) {
                co_return service::common::err(18006, protocol + " TCP Server 同一链路下注册码重复，冲突设备: " + sibling.get<"name">(), 409);
            }
        }
    }
    co_return service::common::Result<void>{};
}

} // namespace

std::string protocolParametersJson(const CreateDeviceBody& body, bool edge) {
    return buildProtocolParametersJson(body, edge);
}

std::string protocolParametersJson(const UpdateDeviceBody& body, bool edge) {
    return buildProtocolParametersJson(body, edge);
}

// MQTT 改标识会从模型回写设备；设备写入也必须先共享锁定所有新旧模型，再锁设备、节点、链路。
ruvia::task<std::vector<std::string>> lockModels(ruvia::db_transaction& transaction, std::string_view id, std::string_view next, std::string_view nextIo) {
    using Device = service::entities::DeviceEntity;
    using Source = service::entities::ExternalIoSourceEntity;
    using Model = service::entities::ProtocolConfigEntity;
    const auto modelId = Model::column<"id">();
    ruvia::db_predicate required;
    if (!id.empty()) {
        ruvia::db_query primary;
        primary.select(Device::column<"protocol_config_id">().to_expr()).from(Device::table_name()).where(sql::activeId<Device>(id));
        ruvia::db_query io;
        io.select(Source::column<"protocol_config_id">().to_expr()).from(Source::table_name()).where(Source::column<"device_id">() == id);
        required = modelId.in(primary) || modelId.in(io);
    }
    if (!next.empty()) {
        required.or_where(modelId == next);
    }
    if (!nextIo.empty()) {
        required.or_where(modelId == nextIo);
    }
    auto models = transaction.repository<Model>().query_builder();
    models.select({ modelId.select() }).where(std::move(required)).order_by(modelId.asc()).lock({ .mode_ = ruvia::db_row_lock::share });
    co_return co_await models.get_scalars<std::string>();
}

ruvia::task<service::common::Result<entities::DeviceConnection>> currentConnection(ruvia::db_transaction& transaction, std::string_view id, bool configuration, std::string_view next, std::string_view nextIo) {
    using Device = service::entities::DeviceEntity;
    using Link = service::entities::LinkEntity;
    using Source = service::entities::ExternalIoSourceEntity;
    std::vector<std::string> models;
    if (configuration) {
        models = co_await lockModels(transaction, id, next, nextIo);
    }
    auto lock = transaction.repository<Device>().query_builder();
    lock.select({ Device::column<"id">().select() }).where(sql::activeId<Device>(id)).lock({ .mode_ = ruvia::db_row_lock::update });
    if (!co_await lock.get_scalar<std::string>()) {
        co_return service::common::err(18001, "设备不存在", 404);
    }
    // 等待期间同一设备可能已经换绑。用锁后的快照读关联，不能按旧方案进行校验或追加逆序锁。
    ruvia::db_query io;
    io.select(sql::text(Source::column<"protocol_config_id">().to_expr())).from(Source::table_name()).where(Source::column<"device_id">() == id);
    auto query = transaction.repository<Device>().query_builder("d");
    const auto code = ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("d").to_expr(), "device_code");
    query.select({ Device::column<"name">("d").select(), Device::column<"remark">("d").select(), { "link_id", sql::text(Device::column<"link_id">("d").to_expr()) }, Link::column<"edge_node_id">("l").coalesce_text(), { "protocol_config_id", sql::text(Device::column<"protocol_config_id">("d").to_expr()) }, Link::column<"execution">("l").select(), { "io_config_id", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(io), sql::text("") }) }, Device::column<"group_id">("d").coalesce_text(), Device::column<"status">("d").select(), { "device_code", ruvia::db_expr::coalesce({ code, sql::text("") }) }, Device::column<"debug_enabled">("d").select() })
        .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .where(Device::column<"id">("d") == id && Device::column<"deleted_at">("d").is_null());
    auto current = co_await query.get_first<entities::DeviceConnection>();
    if (!current) {
        co_return service::common::err(18001, "设备不存在", 404);
    }
    if (configuration) {
        const auto& ioId = current->get<"io_config_id">();
        if (std::ranges::find(models, current->get<"protocol_config_id">()) == models.end() ||
            (!ioId.empty() && std::ranges::find(models, ioId) == models.end())) {
            co_return service::common::err(18006, "设备关联方案已变更，请刷新后重试", 409);
        }
    }
    co_return std::move(*current);
}

ruvia::task<service::common::Result<void>> lockConnectionNodes(ruvia::db_transaction& transaction, std::string_view prior, std::string_view next, std::string_view linkId, bool changingLink) {
    using Node = service::entities::EdgeNodeEntity;
    using Link = service::entities::LinkEntity;
    if (!next.empty() && !ruvia::uuid::try_parse(next)) {
        co_return service::common::err(18002, "边缘节点 ID 无效", 400);
    }
    if (prior.empty() && next.empty() && linkId.empty()) {
        co_return service::common::Result<void>{};
    }
    const auto node = Node::column<"id">();
    ruvia::db_predicate required;
    if (!prior.empty()) {
        required.or_where(node == prior);
    }
    if (!next.empty()) {
        required.or_where(node == next);
    }
    if (!linkId.empty()) {
        ruvia::db_query linked;
        linked.select(Link::column<"edge_node_id">().to_expr()).from(Link::table_name()).where(sql::activeId<Link>(linkId));
        required.or_where(node.in(linked));
    }
    auto query = transaction.repository<Node>().query_builder();
    query.select({ node.select() }).where(std::move(required)).order_by(node.asc()).lock({ .mode_ = changingLink ? ruvia::db_row_lock::update : ruvia::db_row_lock::share });
    (void)co_await query.get_scalars<std::string>();
    co_return service::common::Result<void>{};
}

ruvia::task<void> lockLinks(ruvia::db_transaction& transaction, std::string_view prior, std::string_view next, bool changingIdentity) {
    using Link = service::entities::LinkEntity;
    const auto id = Link::column<"id">();
    auto query = transaction.repository<Link>().query_builder();
    query.select({ id.select() }).where(id == next);
    if (!prior.empty() && prior != next) {
        query.or_where(id == prior);
    }
    query.order_by(id.asc()).lock({ .mode_ = changingIdentity ? ruvia::db_row_lock::update : ruvia::db_row_lock::share });
    (void)co_await query.get_scalars<std::string>();
}

ruvia::task<service::common::Result<void>> validateGroup(ruvia::db_transaction& transaction, const std::optional<ruvia::model_string>& group) {
    if (!group || group->view().empty()) {
        co_return service::common::Result<void>{};
    }
    using Group = service::entities::DeviceGroupEntity;
    auto query = transaction.repository<Group>().query_builder();
    query.select({ Group::column<"id">().select() }).where(sql::activeId<Group>(group->view())).lock({ .mode_ = ruvia::db_row_lock::share });
    if (!co_await query.get_scalar<std::string>()) {
        co_return service::common::err(18003, "设备分组不存在", 400);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> validateDevice(service::middleware::RequestContext& c, ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const CreateDeviceBody& body) {
    co_return co_await validateImpl(c, transaction, resolvedLinkId, body, true);
}

ruvia::task<service::common::Result<void>> validateDevice(service::middleware::RequestContext& c, ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const UpdateDeviceBody& body, std::string_view currentConfigId) {
    co_return co_await validateImpl(c, transaction, resolvedLinkId, body, false, currentConfigId);
}

ruvia::task<service::common::Result<void>> validateRuntimeIdentity(ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const CreateDeviceBody& body) {
    co_return co_await validateRuntimeIdentityImpl(transaction, resolvedLinkId, body, std::nullopt, false);
}

ruvia::task<service::common::Result<void>> validateRuntimeIdentity(ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const UpdateDeviceBody& body, std::string_view excludedId, bool clearTarget) {
    co_return co_await validateRuntimeIdentityImpl(transaction, resolvedLinkId, body, std::string(excludedId), clearTarget);
}

ruvia::task<service::common::Result<void>> ensureUnique(ruvia::db_transaction& transaction, std::string_view linkId, std::string_view name, std::string_view code, std::string_view excluded) {
    if (name.empty() && code.empty()) {
        co_return service::common::Result<void>{};
    }
    using Device = service::entities::DeviceEntity;
    ruvia::db_predicate conflict;
    if (!name.empty()) {
        co_await ruvia::pg_transaction(transaction).advisory_lock(name, message::lock::kDeviceNameSeed);
        conflict.or_where(Device::column<"name">() == name);
    }
    if (!code.empty()) {
        conflict.or_where(Device::column<"link_id">() == linkId && ruvia::pg_column<Device, "protocol_params">().json_text_equals("device_code", code));
    }
    auto query = transaction.repository<Device>().query_builder();
    query.where(Device::column<"deleted_at">().is_null() && Device::column<"id">() != excluded && std::move(conflict));
    if (co_await query.get_exists()) {
        co_return service::common::err(18004, "设备名称已存在或同一链路的设备编码重复", 409);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> requireEdgeDerivedFunctions(const common::DerivedPointPort& rules, ruvia::db_transaction& transaction, std::string_view id) {
    if (const auto gap = co_await service::protocol::ProtocolDerivedService::deviceEdgeDerivedGap(rules, transaction, id)) {
        co_return service::common::err(18002, gap->message, 400);
    }
    co_return service::common::Result<void>{};
}

} // namespace service::device::detail
