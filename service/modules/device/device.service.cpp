#include "service/modules/device/device.service.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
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

#include <ruvia/db_entity_codec.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>
#include <ruvia/model_json.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/telemetry/defaults.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/port.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/external_io/external_io.service.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/endpoint/endpoint.service.h"
#include "service/modules/link/link.tables.entity.h"
#include "service/modules/protocol/derived/derived.service.h"
#include "service/modules/protocol/mqtt/mqtt.service.h"
#include "service/modules/protocol/protocol.tables.entity.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/system/auth/auth.service.h"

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

RUVIA_MODEL(DeviceProtocolParameters, RUVIA_OPTIONAL_FIELD(device_code, ruvia::model_string), RUVIA_OPTIONAL_FIELD(target_id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(online_timeout, std::int64_t), RUVIA_OPTIONAL_FIELD(remote_control, bool), RUVIA_OPTIONAL_FIELD(modbus_mode, ruvia::model_string), RUVIA_OPTIONAL_FIELD(slave_id, std::int64_t), RUVIA_OPTIONAL_FIELD(timezone, ruvia::model_string), RUVIA_OPTIONAL_FIELD(heartbeat, DevicePacketBody), RUVIA_OPTIONAL_FIELD(registration, DevicePacketBody), RUVIA_OPTIONAL_FIELD(parameters, ruvia::json_object), RUVIA_OPTIONAL_FIELD(sort_order, std::int64_t));

DevicePacketBody storedPacket(const std::optional<DevicePacketBody>& packet = std::nullopt) {
    auto stored = packet ? packet->clone() : DevicePacketBody{};
    if (!stored.get<"mode">()) {
        stored.set<"mode">("OFF");
    }
    return stored;
}

template <typename Body>
DeviceProtocolParameters protocolParameters(const Body& body, bool edge) {
    constexpr bool creating = std::is_same_v<Body, CreateDeviceBody>;
    DeviceProtocolParameters params{};
    if (const auto& code = body.template optional<"deviceCode">()) {
        params.set<"device_code">(*code);
    }
    if (const auto& target = body.template get<"targetId">(); target && (!creating || !target->view().empty())) {
        params.set<"target_id">(*target);
    }
    if (const auto timeout = body.template get<"onlineTimeout">(); creating || timeout) {
        params.set<"online_timeout">(timeout.value_or(300));
    }
    if (const auto remote = body.template get<"remoteControl">(); creating || remote) {
        params.set<"remote_control">(remote.value_or(true));
    }
    if (const auto& mode = body.template get<"modbusMode">()) {
        params.set<"modbus_mode">(*mode);
    }
    if (const auto slave = body.template get<"slaveId">()) {
        params.set<"slave_id">(*slave);
    }
    if (const auto& timezone = body.template get<"timezone">(); creating || timezone) {
        params.set<"timezone">(timezone && (!creating || !timezone->view().empty()) ? timezone->view() : service::message::device::kDefaultTimezone);
    }
    if (const auto& heartbeat = body.template get<"heartbeat">(); creating || heartbeat) {
        params.set<"heartbeat">(storedPacket(heartbeat));
    }
    if (const auto& registration = body.template get<"registration">(); creating || registration) {
        params.set<"registration">(edge ? storedPacket() : storedPacket(registration));
    }
    if (const auto& parameters = body.template get<"parameters">()) {
        params.set<"parameters">(*parameters);
    } else if constexpr (creating) {
        params.set<"parameters">(ruvia::json_object{});
    }
    if constexpr (creating) {
        if (const auto sort = body.template get<"sortOrder">()) {
            params.set<"sort_order">(*sort);
        }
    }
    return params;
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
    if (const auto gap = co_await service::protocol::ProtocolDerivedService::deviceEdgeDerivedGap(rules, transaction, id)) {
        service::common::fail(18002, gap->message, 400);
    }
}

struct DeviceWrite final {
    bool device{};
    bool configuration{};
    bool statusChanged{};
    bool codeChanged{};
    bool groupChanged{};
    bool retiredDebug{};
    std::string links;
    std::string ioNodes;
    std::array<std::string, 2> snapshots;

    static void add(std::string& ids, std::string_view id) {
        if (!ids.empty()) {
            if (ids == id) {
                return;
            }
            ids.push_back(',');
        }
        ids.append(id);
    }

    void notify(middleware::RequestContext& c, std::string_view id) const {
        namespace topic = message::live::topic;
        if (groupChanged) {
            common::changed(c, topic::kDeviceAccess, id);
        }
        if (statusChanged || codeChanged) {
            common::policiesChanged(c, statusChanged ? topic::kDevice : topic::kAlertRule, id);
        }
        if (configuration) {
            common::configurationChanged(c, id);
        }
        if (retiredDebug) {
            common::outboxPublished(c);
        }
        if (device) {
            common::changed(c, message::live::topic::kDevice, id);
        }
        if (!links.empty()) {
            common::changed(c, message::live::topic::kLink, links);
        }
        if (!ioNodes.empty()) {
            common::changed(c, message::live::topic::kEdgeIo, ioNodes);
        }
        if (!snapshots[0].empty() || !snapshots[1].empty()) {
            common::outboxReady(c);
        }
    }

    ruvia::task<void> deliver(middleware::RequestContext& c) const {
        for (const auto& eventId : snapshots) {
            if (!eventId.empty()) {
                (void)co_await common::queueEdgeSnapshot(c, eventId);
            }
        }
    }
};

// MQTT 改标识会从模型回写设备；设备写入也必须先共享锁定所有新旧模型，再锁设备、节点、链路。
ruvia::task<std::vector<std::string>> lockModels(ruvia::db_transaction& transaction, std::string_view id, std::string_view next, std::string_view nextIo) {
    using Device = entities::DeviceEntity;
    using Source = entities::ExternalIoSourceEntity;
    using Model = service::protocol::entities::ProtocolConfigEntity;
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

std::string_view ioModel(const auto& body) {
    const auto& io = body.template get<"externalIo">();
    return io ? io->template get<"protocolConfigId">().view() : std::string_view{};
}

ruvia::task<entities::DeviceConnection> currentConnection(ruvia::db_transaction& transaction, std::string_view id, bool configuration, std::string_view next = {}, std::string_view nextIo = {}) {
    using Device = entities::DeviceEntity;
    using Link = service::link::entities::LinkEntity;
    using Source = entities::ExternalIoSourceEntity;
    std::vector<std::string> models;
    if (configuration) {
        models = co_await lockModels(transaction, id, next, nextIo);
    }
    auto lock = transaction.repository<Device>().query_builder();
    lock.select({ Device::column<"id">().select() }).where(sql::activeId<Device>(id)).lock({ .mode_ = ruvia::db_row_lock::update });
    if (!co_await lock.get_scalar<std::string>()) {
        service::common::fail(18001, "设备不存在", 404);
    }
    // 等待期间同一设备可能已经换绑。用锁后的快照读关联，不能按旧方案进行校验或追加逆序锁。
    ruvia::db_query io;
    io.select(sql::text(Source::column<"protocol_config_id">().to_expr())).from(Source::table_name()).where(Source::column<"device_id">() == id);
    auto query = transaction.repository<Device>().query_builder("d");
    const auto code = ruvia::pg_expr::json_get_text(Device::column<"protocol_params">("d").to_expr(), "device_code");
    query.select({ { "link_id", sql::text(Device::column<"link_id">("d").to_expr()) }, Link::column<"edge_node_id">("l").coalesce_text(), { "protocol_config_id", sql::text(Device::column<"protocol_config_id">("d").to_expr()) }, Link::column<"execution">("l").select(), { "io_config_id", ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(io), sql::text("") }) }, Device::column<"group_id">("d").coalesce_text(), Device::column<"status">("d").select(), { "device_code", ruvia::db_expr::coalesce({ code, sql::text("") }) }, Device::column<"debug_enabled">("d").select() })
        .join<Link>(ruvia::db_join_type::inner, "l", Link::column<"id">("l") == Device::column<"link_id">("d"))
        .where(Device::column<"id">("d") == id && Device::column<"deleted_at">("d").is_null());
    auto current = co_await query.get_first<entities::DeviceConnection>();
    if (!current) {
        service::common::fail(18001, "设备不存在", 404);
    }
    if (configuration) {
        const auto& ioId = current->get<"io_config_id">();
        if (std::ranges::find(models, current->get<"protocol_config_id">()) == models.end() ||
            (!ioId.empty() && std::ranges::find(models, ioId) == models.end())) {
            service::common::fail(18006, "设备关联方案已变更，请刷新后重试", 409);
        }
    }
    co_return std::move(*current);
}

auto linkProtocolQuery(ruvia::db_transaction& transaction, std::string_view linkId, std::string_view configId) {
    using Link = service::link::entities::LinkEntity;
    using Model = service::protocol::entities::ProtocolConfigEntity;
    auto query = transaction.repository<Link>().query_builder("l");
    query.join_using<Model>(ruvia::db_join_type::inner, "p", { Link::column_name<"protocol">() })
        .where(Link::column<"id">("l") == linkId && Model::column<"id">("p") == configId && Link::column<"deleted_at">("l").is_null() && Model::column<"deleted_at">("p").is_null());
    return query;
}

ruvia::task<void> lockConnectionNodes(ruvia::db_transaction& transaction, std::string_view prior, std::string_view next, std::string_view linkId, bool changingLink) {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    using Link = service::link::entities::LinkEntity;
    if (!next.empty() && !ruvia::uuid::try_parse(next)) {
        service::common::fail(18002, "边缘节点 ID 无效", 400);
    }
    if (prior.empty() && next.empty() && linkId.empty()) {
        co_return;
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
}

ruvia::task<void> lockLinks(ruvia::db_transaction& transaction, std::string_view prior, std::string_view next, bool changingIdentity) {
    using Link = service::link::entities::LinkEntity;
    const auto id = Link::column<"id">();
    auto query = transaction.repository<Link>().query_builder();
    query.select({ id.select() }).where(id == next);
    if (!prior.empty() && prior != next) {
        query.or_where(id == prior);
    }
    query.order_by(id.asc()).lock({ .mode_ = changingIdentity ? ruvia::db_row_lock::update : ruvia::db_row_lock::share });
    (void)co_await query.get_scalars<std::string>();
}

ruvia::task<void> validateGroup(ruvia::db_transaction& transaction, const std::optional<ruvia::model_string>& group) {
    if (!group || group->view().empty()) {
        co_return;
    }
    using Group = entities::DeviceGroupEntity;
    auto query = transaction.repository<Group>().query_builder();
    query.select({ Group::column<"id">().select() }).where(sql::activeId<Group>(group->view())).lock({ .mode_ = ruvia::db_row_lock::share });
    if (!co_await query.get_scalar<std::string>()) {
        service::common::fail(18003, "设备分组不存在", 400);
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
            service::protocol::ProtocolMqttService::validateMqttDeviceValues(common::requirePort<common::MqttReportPort>(c, "MQTT report port is not registered"), config, values);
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
ruvia::task<void> validateRuntimeIdentity(ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const Body& body, std::optional<std::string> excludedId, bool clearTarget = false) {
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
    currentDevice.select({ ruvia::db_expr::column(entities::DeviceEntity::column_name<"link_id">()), ruvia::db_expr::column(entities::DeviceEntity::column_name<"protocol_config_id">()), ruvia::db_expr::column(entities::DeviceEntity::column_name<"protocol_params">()) })
        .from(entities::DeviceEntity::table_name())
        .where((ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(excluded)) && ruvia::db_expr::column(entities::DeviceEntity::column_name<"deleted_at">()).is_null());
    const auto currentParams = entities::DeviceEntity::column<"protocol_params">("current").to_expr();
    const auto candidateLink = ruvia::db_expr::coalesce({ sql::nullableUuid(inLinkId), entities::DeviceEntity::column<"link_id">("current").to_expr() });
    const auto candidateTarget = clearTarget || body.template get<"targetId">()
        ? sql::text(inTargetId)
        : ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(currentParams, "target_id"), ruvia::db_expr::value("") });
    const auto candidateConfig = ruvia::db_expr::coalesce({ sql::nullableUuid(inConfigId), entities::DeviceEntity::column<"protocol_config_id">("current").to_expr() });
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

    // 边缘串口和单目标 TCP 连接没有 target_id，空目标也占用协议地址。
    if (linkMode == "TCP Client" || linkMode.empty()) {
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

ruvia::task<void> ensureUnique(ruvia::db_transaction& transaction, std::string_view linkId, std::string_view name, std::string_view code, std::string_view excluded = kNilUuid) {
    if (name.empty() && code.empty()) {
        co_return;
    }
    using Device = entities::DeviceEntity;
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
        service::common::fail(18004, "设备名称已存在或同一链路的设备编码重复", 409);
    }
}

} // namespace

ruvia::task<void> DeviceService::create(service::middleware::RequestContext& c, const CreateDeviceBody& input) {
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const auto result = co_await infra::database::commitAndNotify(infra::database::onRow<service::protocol::entities::ProtocolConfigEntity>(c, input.get<"protocolConfigId">().view()), [&c, &input, &id](ruvia::db_transaction& transaction) -> ruvia::task<DeviceWrite> {
        DeviceWrite write;
        const auto& body = input;
        co_await validateGroup(transaction, body.get<"groupId">());
        std::string resolvedLinkId = str(body.get<"linkId">());
        (void)co_await lockModels(transaction, {}, body.get<"protocolConfigId">().view(), ioModel(body));
        co_await lockConnectionNodes(transaction, {}, body.get<"edgeConnection">() ? str(body.get<"edgeConnection">()->get<"edgeNodeId">()) : std::string{}, resolvedLinkId, true);
        if (body.get<"edgeConnection">()) {
            if (!resolvedLinkId.empty()) {
                service::common::fail(18002, "本地链路和边缘连接不能同时配置", 400);
            }
            auto endpoint = co_await service::link::LinkEndpointService::configure(c, transaction, *body.get<"edgeConnection">());
            resolvedLinkId = std::move(endpoint.id);
            if (endpoint.changed) {
                write.links = resolvedLinkId;
            }
        }

        if (!resolvedLinkId.empty()) {
            co_await lockLinks(transaction, {}, resolvedLinkId, true);
        }
        co_await validate(c, transaction, resolvedLinkId, body, true);
        co_await ensureUnique(transaction, resolvedLinkId, body.get<"name">().view(), body.get<"deviceCode">().view());
        co_await validateRuntimeIdentity(transaction, resolvedLinkId, body, std::nullopt);
        const auto& linkId = resolvedLinkId;
        auto channelQueryBuilder = transaction.repository<service::link::entities::LinkEntity>().query_builder();
        channelQueryBuilder.select({ { "edge_node_id", ruvia::db_expr::coalesce({ sql::text(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">())), ruvia::db_expr::value("") }) }, service::link::entities::LinkEntity::column<"protocol">().select() }).where((ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">()) == sql::uuid(linkId)) && ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"deleted_at">()).is_null());
        const auto channel = co_await channelQueryBuilder.get_first();
        if (!channel) {
            service::common::fail(18003, "通道不存在", 400);
        }
        std::string edgeNodeId(channel->get<"edge_node_id">());
        const auto protocolConfigId = body.get<"protocolConfigId">().view();
        entities::DeviceEntity device;
        ruvia::apply_model_patch(device, body);
        device.set<"id">(id)
            .set<"link_id">(linkId)
            .set<"protocol_config_id">(protocolConfigId)
            .set<"protocol_params">(ruvia::to_json(protocolParameters(body, !edgeNodeId.empty())))
            .set<"created_by">(c.userId);
        if (const auto& group = body.get<"groupId">(); group && !group->view().empty()) {
            device.set<"group_id">(*group);
        }
        if (device.has_value<"remark">() && device.get<"remark">().empty()) {
            device.set_null<"remark">();
        }
        (void)co_await transaction.repository<entities::DeviceEntity>().insert(device);
        write.device = true;
        write.configuration = true;
        const auto& derivedRules = common::requirePort<common::DerivedPointPort>(c, "Derived point port is not registered");
        if (channel->get<"protocol">() == "ExternalIO") {
            DeviceExternalIoBody io{};
            io.set<"protocolConfigId">(protocolConfigId);
            DeviceExternalIoService::validateStandalone(body, protocolConfigId);
            co_await DeviceExternalIoService::save(derivedRules, transaction, id, linkId, protocolConfigId, io);
            write.ioNodes = edgeNodeId;
        } else if (body.get<"externalIo">()) {
            co_await DeviceExternalIoService::save(derivedRules, transaction, id, linkId, protocolConfigId, *body.get<"externalIo">());
            write.ioNodes = edgeNodeId;
        }
        co_await requireEdgeDerivedFunctions(derivedRules, transaction, id);
        co_await service::auth::ResourceAcl::grantCreatorManage(
            transaction,
            c.worker_state<service::common::UuidV7State>(),
            c.userId,
            "device",
            id
        );
        write.snapshots[0] = co_await service::common::stageEdgeSnapshot(c, transaction, edgeNodeId, c.userId);
        co_return write;
    },
                                                                  [&](const DeviceWrite& write) {
                                                                      write.notify(c, id);
                                                                      common::changed(c, message::live::topic::kAuth);
                                                                  });
    co_await result.deliver(c);
}

ruvia::task<void> DeviceService::reorder(service::middleware::RequestContext& c, const ReorderDevicesBody& body) {
    std::vector<std::string> ids;
    std::set<std::string_view> seen;
    ids.reserve(body.get<"deviceIds">().size());
    for (const auto& entry : body.get<"deviceIds">()) {
        const auto id = ruvia::uuid::try_parse(entry.view());
        if (!id || !seen.emplace(ids.emplace_back(id->to_string())).second) {
            service::common::fail(18002, "设备排序列表包含无效或重复的设备 ID", 400);
        }
    }
    co_await DeviceAccessService::requireAll(c, ids, DeviceAccessLevel::owner);

    using Device = entities::DeviceEntity;
    using Group = entities::DeviceGroupEntity;
    using Expr = ruvia::db_expr;
    const auto groupId = body.get<"groupId">() ? body.get<"groupId">()->view() : std::string_view{};
    (void)co_await infra::database::commitAndNotify(infra::database::onRow<Device>(c, ids.front()), [&](ruvia::db_transaction& transaction) -> ruvia::task<entities::DeviceOrderResult> {
        auto devices = transaction.repository<Device>();
        auto result = devices.query_builder();
        ruvia::db_query incoming;
        for (std::size_t i = 0; i < ids.size(); ++i) {
            incoming.values({ sql::uuid(ids[i]), sql::integer(static_cast<std::int64_t>(i)) });
        }
        const std::array<ruvia::borrowed_text, 2> columns{ { "id", "position" } };
        result.with("incoming", incoming, { .columns_ = columns });

        // 与单设备写入同序：先验证并锁定目标组，再按 ID 锁设备。
        auto validGroup = sql::boolean(true).is_true();
        if (!groupId.empty()) {
            ruvia::db_query group;
            group.select(Group::column<"id">("g").to_expr())
                .from(Group::table_name(), "g")
                .where(Group::column<"id">("g") == groupId && Group::column<"deleted_at">("g").is_null())
                .lock({ .mode_ = ruvia::db_row_lock::share });
            result.with("valid_group", group);
            ruvia::db_query valid;
            valid.select(sql::integer(1)).from("valid_group");
            validGroup = ruvia::db_predicate::exists(valid);
        }

        // Check the complete set under ordered row locks before applying any changes.
        ruvia::db_query locked;
        const auto id = Device::column<"id">("d").to_expr();
        locked.select({ id, Expr::table_column("incoming", "position"), Device::column<"group_id">("d").to_expr(), Expr(ruvia::pg_expr::json_get(Device::column<"protocol_params">("d").to_expr(), "sort_order")).as("old_position") })
            .from(Device::table_name(), "d")
            .join(ruvia::db_join_type::inner, "incoming", "incoming", id == Expr::table_column("incoming", "id"))
            .where(Device::column<"deleted_at">("d").is_null() && validGroup)
            .order_by(id)
            .lock({ .mode_ = ruvia::db_row_lock::update });
        result.with("locked", locked);
        ruvia::db_query count;
        count.select(Expr::count()).from("locked");
        const auto complete = Expr::subquery(count) == Expr::value(static_cast<std::int64_t>(ids.size()));
        auto update = devices.update_builder("target");
        ruvia::pg_write_query_builder(update).update_from_cte("locked");
        const auto params = Device::column<"protocol_params">("target").to_expr();
        const auto position = Expr::call("to_jsonb", { Expr::table_column("locked", "position") });
        auto changed = Expr::table_column("locked", "old_position").is_distinct_from(position);
        const auto moved = Expr::table_column("locked", "group_id").is_distinct_from(sql::nullableUuid(groupId));
        update.set(Device::column<"protocol_params">().set(ruvia::pg_expr::jsonb_set(params, { "sort_order" }, position)))
            .set(Device::column<"updated_at">().set_now())
            .where(Device::column<"id">("target").to_expr() == Expr::table_column("locked", "id"))
            .and_where(complete);
        if (body.is_present<"groupId">()) {
            update.set(Device::column<"group_id">().set_null_if_empty(groupId));
            changed = changed || moved;
        }
        update.and_where(changed).returning({ Device::column<"id">("target").select() });
        result.with("updated", update.query()).from_nothing();
        ruvia::db_query updated;
        updated.select(Expr::call("string_agg", { sql::text(Expr::table_column("updated", "id")), sql::text(",") })).from("updated");
        auto movedIds = sql::text("");
        if (body.is_present<"groupId">()) {
            ruvia::db_query members;
            members.select(Expr::call("string_agg", { sql::text(Expr::table_column("locked", "id")), sql::text(",") })).from("locked").where(moved);
            movedIds = Expr::coalesce({ Expr::subquery(members), sql::text("") });
        }
        result.select({ { "complete", complete }, { "valid_group", validGroup }, { "updated_ids", Expr::coalesce({ Expr::subquery(updated), sql::text("") }) }, { "moved_ids", movedIds } });
        auto outcome = (co_await result.get_first<entities::DeviceOrderResult>()).value();
        if (!outcome.get<"valid_group">()) {
            service::common::fail(18003, "设备分组不存在", 400);
        }
        if (!outcome.get<"complete">()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        co_return outcome;
    },
                                                    [&c](const entities::DeviceOrderResult& outcome) {
                                                        if (const auto& movedIds = outcome.get<"moved_ids">(); !movedIds.empty()) {
                                                            common::changed(c, message::live::topic::kDeviceAccess, movedIds);
                                                        }
                                                        if (const auto& updatedIds = outcome.get<"updated_ids">(); !updatedIds.empty()) {
                                                            common::changed(c, message::live::topic::kDevice, updatedIds);
                                                        }
                                                    });
}

ruvia::task<void> DeviceService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeviceBody& input) {
    const auto& body = input;
    co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner);
    const auto result = co_await infra::database::commitAndNotify(infra::database::onRow<entities::DeviceEntity>(c, id), [&c, id, &body](ruvia::db_transaction& transaction) -> ruvia::task<DeviceWrite> {
        DeviceWrite write;
        std::string resolvedLinkId = str(body.get<"linkId">());
        const bool changingLink = !resolvedLinkId.empty() || body.get<"edgeConnection">();
        const bool identity = changingLink || body.get<"protocolConfigId">() || body.get<"deviceCode">() || body.get<"slaveId">() || body.get<"targetId">() || body.get<"registration">() || body.get<"parameters">();
        const bool configuration = identity || body.is_present<"externalIo">() || body.get<"heartbeat">() || body.get<"timezone">() || body.get<"modbusMode">() || body.get<"remoteControl">() || body.get<"onlineTimeout">();
        co_await validateGroup(transaction, body.get<"groupId">());
        const auto current = co_await currentConnection(transaction, id, configuration, str(body.get<"protocolConfigId">()), ioModel(body));
        const auto& currentEdgeNodeId = current.get<"edge_node_id">();
        if (configuration) {
            co_await lockConnectionNodes(transaction, currentEdgeNodeId, body.get<"edgeConnection">() ? str(body.get<"edgeConnection">()->get<"edgeNodeId">()) : std::string{}, resolvedLinkId, changingLink);
        }
        if (body.get<"edgeConnection">()) {
            if (!resolvedLinkId.empty()) {
                service::common::fail(18002, "本地链路和边缘连接不能同时配置", 400);
            }
            auto endpoint = co_await service::link::LinkEndpointService::configure(c, transaction, *body.get<"edgeConnection">(), id);
            resolvedLinkId = std::move(endpoint.id);
            if (endpoint.changed) {
                write.links = resolvedLinkId;
            }
        }
        const auto& currentLinkId = current.get<"link_id">();
        const auto& currentProtocolConfigId = current.get<"protocol_config_id">();
        const auto& currentExecution = current.get<"execution">();
        const auto& targetLinkId = resolvedLinkId.empty() ? currentLinkId : resolvedLinkId;
        const std::string_view targetProtocolConfigId = body.get<"protocolConfigId">() ? body.get<"protocolConfigId">()->view() : std::string_view(currentProtocolConfigId);
        const bool connectionChanged = targetLinkId != currentLinkId || targetProtocolConfigId != currentProtocolConfigId;
        const bool hadIo = !current.get<"io_config_id">().empty();
        using Link = service::link::entities::LinkEntity;
        std::optional<Link> target;
        if (configuration) {
            co_await lockLinks(transaction, currentLinkId, targetLinkId, identity);
            co_await validate(c, transaction, targetLinkId, body, false, currentProtocolConfigId);
            auto targetQueryBuilder = linkProtocolQuery(transaction, targetLinkId, targetProtocolConfigId);
            targetQueryBuilder.select({ Link::column<"edge_node_id">("l").coalesce_text(), Link::column<"protocol">("l").select() });
            target = co_await targetQueryBuilder.get_first();
            if (!target) {
                service::common::fail(18003, "通道或设备类型不存在，或协议不一致", 400);
            }
        }
        const auto& targetEdgeNodeId = target ? target->get<"edge_node_id">() : currentEdgeNodeId;
        const bool targetEdge = !targetEdgeNodeId.empty();
        const bool standaloneIo = target && target->get<"protocol">() == "ExternalIO";
        const bool ioChanged = connectionChanged || body.is_present<"externalIo">() || (standaloneIo && !hadIo);
        std::optional<DeviceExternalIoBody> retainedIo;
        const DeviceExternalIoBody* ioConfiguration = nullptr;
        if (standaloneIo) {
            DeviceExternalIoService::validateStandalone(body, targetProtocolConfigId);
            retainedIo.emplace().set<"protocolConfigId">(targetProtocolConfigId);
        } else if (body.is_present<"externalIo">()) {
            ioConfiguration = body.get<"externalIo">() ? &*body.get<"externalIo">() : nullptr;
        } else if (ioChanged && hadIo) {
            retainedIo = co_await DeviceExternalIoService::load(transaction.repository<entities::ExternalIoSourceEntity>(), id);
        }
        if (retainedIo) {
            ioConfiguration = &*retainedIo;
        }
        if (ioChanged && hadIo) {
            co_await DeviceExternalIoService::clear(transaction, id);
            write.ioNodes = currentEdgeNodeId;
        }
        const auto name = body.get<"name">() ? body.get<"name">()->view() : std::string_view{};
        const auto code = body.get<"deviceCode">() ? body.get<"deviceCode">()->view() : (targetLinkId != currentLinkId ? std::string_view(current.get<"device_code">()) : std::string_view{});
        co_await ensureUnique(transaction, targetLinkId, name, code, id);
        const bool clearTarget = connectionChanged && !body.get<"targetId">();
        if (identity || body.get<"heartbeat">()) {
            co_await validateRuntimeIdentity(transaction, targetLinkId, body, std::string(id), clearTarget);
        }

        using Device = entities::DeviceEntity;
        Device changes;
        ruvia::apply_model_patch(changes, body);
        if (targetLinkId != currentLinkId) {
            changes.set<"link_id">(targetLinkId);
        }
        if (body.get<"protocolConfigId">()) {
            changes.set<"protocol_config_id">(targetProtocolConfigId);
        }
        if (changes.has_value<"remark">() && changes.get<"remark">().empty()) {
            changes.set_null<"remark">();
        }

        const auto& group = body.get<"groupId">();
        write.groupChanged = group && (group->view().empty() ? !current.get<"group_id">().empty() : ruvia::uuid::try_parse(group->view())->to_string() != current.get<"group_id">());
        const auto patch = ruvia::to_json(protocolParameters(body, targetEdge));
        const bool hasPatch = patch != "{}";
        const auto sort = body.get<"sortOrder">();
        write.statusChanged = body.get<"status">() && body.get<"status">()->view() != current.get<"status">();
        write.codeChanged = body.get<"deviceCode">() && body.get<"deviceCode">()->view() != current.get<"device_code">();
        write.configuration = connectionChanged || ioChanged || hasPatch || write.statusChanged || body.get<"name">() || !write.links.empty();
        if (changes.is_dirty() || group || sort || hasPatch || clearTarget) {
            auto updateBuilder = transaction.repository<Device>().update_builder();
            if (changes.is_dirty()) {
                updateBuilder.set(changes);
            }
            if (group) {
                updateBuilder.set(Device::column<"group_id">().set_null_if_empty(group->view()));
            }
            if (clearTarget || hasPatch || sort) {
                // 只替换提交的顶层字段；parameters 内的 null 属于业务数据。
                auto params = Device::column<"protocol_params">().to_expr();
                if (clearTarget) {
                    params = ruvia::pg_expr::json_delete(params, "target_id");
                }
                if (hasPatch) {
                    params = ruvia::pg_expr::json_concat(params, ruvia::db_expr::value(patch).cast(ruvia::db_data_type::jsonb));
                }
                if (sort) {
                    const auto value = ruvia::db_expr::value(*sort).cast(ruvia::db_data_type::big_int);
                    params = ruvia::pg_expr::jsonb_set(params, { "sort_order" }, ruvia::db_expr::call("to_jsonb", { value }));
                }
                updateBuilder.set(Device::column<"protocol_params">().set(params));
            }
            updateBuilder.set(Device::column<"updated_at">().set_now()).where(Device::column<"id">() == id);
            write.device = (co_await updateBuilder.execute()).affected_rows() != 0;
        }
        if (ioChanged) {
            const auto& derivedRules = common::requirePort<common::DerivedPointPort>(c, "Derived point port is not registered");
            if (ioConfiguration) {
                co_await DeviceExternalIoService::save(derivedRules, transaction, id, targetLinkId, targetProtocolConfigId, *ioConfiguration);
                DeviceWrite::add(write.ioNodes, targetEdgeNodeId);
            }
            co_await requireEdgeDerivedFunctions(derivedRules, transaction, id);
        }
        if (connectionChanged && currentExecution == "edge" && co_await service::link::LinkEndpointService::retireUnused(transaction, currentLinkId)) {
            DeviceWrite::add(write.links, currentLinkId);
        }
        if (write.configuration) {
            write.device = true;
            write.snapshots[0] = co_await service::common::stageEdgeSnapshot(c, transaction, currentEdgeNodeId, c.userId);
            if (targetEdgeNodeId != currentEdgeNodeId) {
                write.snapshots[1] = co_await service::common::stageEdgeSnapshot(c, transaction, targetEdgeNodeId, c.userId);
            }
        }
        co_return write;
    },
                                                                  [&](const DeviceWrite& write) {
                                                                      write.notify(c, id);
                                                                  });
    co_await result.deliver(c);
}

ruvia::task<void> DeviceService::remove(service::middleware::RequestContext& c, std::string_view id) {
    co_await DeviceAccessService::require(c, id, DeviceAccessLevel::owner);
    const auto result = co_await infra::database::commitAndNotify(infra::database::onRow<entities::DeviceEntity>(c, id), [&c, id](ruvia::db_transaction& transaction) -> ruvia::task<DeviceWrite> {
        DeviceWrite write;
        const auto current = co_await currentConnection(transaction, id, true);
        const auto& edgeNodeId = current.get<"edge_node_id">();
        co_await lockConnectionNodes(transaction, edgeNodeId, {}, {}, true);
        co_await lockLinks(transaction, {}, current.get<"link_id">(), true);
        auto removeQueryBuilder = transaction.repository<entities::DeviceEntity>().update_builder();
        removeQueryBuilder.set(entities::DeviceEntity::column<"deleted_at">().set_now()).set(entities::DeviceEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(entities::DeviceEntity::column_name<"id">()) == sql::uuid(id));
        write.device = (co_await removeQueryBuilder.execute()).affected_rows() != 0;
        write.configuration = write.device;
        write.statusChanged = write.device;
        write.retiredDebug = write.device && current.get<"debug_enabled">();
        if (!current.get<"io_config_id">().empty()) {
            write.ioNodes = edgeNodeId;
        }
        if (!edgeNodeId.empty() && co_await service::link::LinkEndpointService::retireUnused(transaction, current.get<"link_id">())) {
            write.links = current.get<"link_id">();
        }
        write.snapshots[0] = co_await service::common::stageEdgeSnapshot(c, transaction, edgeNodeId, c.userId);
        co_return write;
    },
                                                                  [&](const DeviceWrite& write) {
                                                                      write.notify(c, id);
                                                                  });
    co_await result.deliver(c);
}

} // namespace service::device
