#include "service/modules/link/endpoint/endpoint.service.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <utility>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/entities/device.entity.h"
#include "service/entities/edge_node.entity.h"
#include "service/entities/link.entity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.error.h"
#include "service/modules/link/link.internal.h"
#include "service/utils/network.h"

namespace service::link {

namespace {

namespace sql = service::common::database;

struct EdgeEndpoint final {
    const LinkEndpointBody& endpoint;
    std::string nodeId;
    std::string protocol;
    std::string transport;
    std::string interfaceName;

    service::common::Result<void> validate() const;
    ruvia::task<service::common::Result<void>> requireNodeSupport(ruvia::db_transaction& tx) const;
    std::string serialize() const;
    ruvia::task<std::optional<entities::EndpointMatch>> find(ruvia::db_transaction& tx, std::string_view deviceId) const;
    ruvia::task<service::common::Result<bool>> activate(ruvia::db_transaction& tx, const entities::EndpointMatch& match, std::string_view deviceId) const;
};

service::common::Result<void> EdgeEndpoint::validate() const {
    if (protocol == "ExternalIO" || transport == "io") {
        if (protocol != "ExternalIO" || transport != "io" || endpoint.get<"interfaceName">() || endpoint.get<"mode">() || endpoint.get<"ip">() || endpoint.get<"port">() || endpoint.get<"targets">() || endpoint.get<"baudRate">() || endpoint.get<"dataBits">() || endpoint.get<"stopBits">() || endpoint.get<"parity">() || endpoint.get<"rs485">()) {
            return service::common::err(kInvalidRequestErrorCode, "独立外部 IO 不使用网络或串口参数", 400);
        }
        return {};
    }
    if (interfaceName.size() > 96) {
        return service::common::err(kInvalidRequestErrorCode, "接口名称过长", 400);
    }
    if (transport == "serial") {
        if (protocol == "S7" || protocol == "MC" || protocol == "FINS") {
            return service::common::err(kInvalidRequestErrorCode, "所选 PLC 协议仅支持 TCP", 400);
        }
        const auto baud = endpoint.get<"baudRate">().value_or(9600);
        const auto bits = endpoint.get<"dataBits">().value_or(8);
        const auto stops = endpoint.get<"stopBits">().value_or(1);
        const auto parity = endpoint.get<"parity">() ? endpoint.get<"parity">()->view() : std::string_view("none");
        if (baud < 300 || baud > 4000000 || bits < 5 || bits > 8 || stops < 1 || stops > 2 ||
            (parity != "none" && parity != "odd" && parity != "even")) {
            return service::common::err(kInvalidRequestErrorCode, "串口参数无效", 400);
        }
    } else if (transport == "tcp") {
        const auto mode = required(endpoint.get<"mode">(), "请选择 TCP 模式");
        if (!mode) {
            return service::common::err(mode.error());
        }
        const auto ip = required(endpoint.get<"ip">(), "请输入 IP 地址");
        if (!ip) {
            return service::common::err(ip.error());
        }
        const auto port = endpoint.get<"port">().value_or(0);
        if (!service::utils::network::parseIpv4(*ip) || port < 1 || port > 65535 || (*mode != "TCP Client" && *mode != "TCP Server")) {
            return service::common::err(kInvalidRequestErrorCode, "TCP 参数无效", 400);
        }
    } else {
        return service::common::err(kInvalidRequestErrorCode, "传输类型无效", 400);
    }
    return {};
}

ruvia::task<service::common::Result<void>> EdgeEndpoint::requireNodeSupport(ruvia::db_transaction& tx) const {
    using Node = service::entities::EdgeNodeEntity;
    auto nodeQueryBuilder = tx.repository<Node>().query_builder();
    nodeQueryBuilder.where(Node::column<"id">() == nodeId && Node::column<"enrollment_status">() == "approved")
        .and_where(ruvia::pg_column<Node, "capability">().json_text_equals("deviceConfig", "true"));
    if (protocol == "MC" || protocol == "FINS" || protocol == "DLT645" || protocol == "ExternalIO") {
        nodeQueryBuilder.and_where(ruvia::pg_expr::json_has_key(ruvia::pg_expr::json_get(Node::column<"capability">().to_expr(), "protocols"), protocol));
    }
    if (!co_await nodeQueryBuilder.get_exists()) {
        co_return service::common::err(kInvalidRequestErrorCode, "节点未批准或不支持采集配置", 400);
    }
    using Resource = service::entities::EdgeNodeResourceEntity;
    if (transport == "serial") {
        auto serialQueryBuilder = tx.repository<Resource>().query_builder();
        serialQueryBuilder.where(Resource::column<"node_id">() == nodeId)
            .and_where(Resource::column<"kind">() == "serial")
            .and_where(Resource::column<"resource_key">() == interfaceName)
            .and_where(Resource::column<"available">().is_true());
        if (!co_await serialQueryBuilder.get_exists()) {
            co_return service::common::err(kStateConflictErrorCode, "所选串口不存在或当前不可用", 409);
        }
    } else if (transport == "tcp") {
        auto networkQueryBuilder = tx.repository<Resource>().query_builder();
        networkQueryBuilder.select({ Resource::column<"ipv4">().select() })
            .where(Resource::column<"node_id">() == nodeId)
            .and_where(Resource::column<"kind">() == "interface")
            .and_where(Resource::column<"resource_key">() == interfaceName)
            .and_where(Resource::column<"ipv4">() != "");
        const auto network = co_await networkQueryBuilder.get_scalar<std::string>();
        if (!network) {
            co_return service::common::err(kStateConflictErrorCode, "所选网口不存在或未上报 IPv4", 409);
        }
        const auto mode = endpoint.get<"mode">()->view();
        const auto ip = endpoint.get<"ip">()->view();
        if ((protocol == "S7" && mode != "TCP Client") || (protocol == "SL651" && mode != "TCP Server")) {
            co_return service::common::err(kInvalidRequestErrorCode, "协议不支持所选 TCP 模式", 400);
        }
        if (mode == "TCP Server" && ip != "0.0.0.0" && ip != *network) {
            co_return service::common::err(kInvalidRequestErrorCode, "监听地址必须是所选网口地址", 400);
        }
    }
    if (transport == "serial" || (transport == "tcp" && endpoint.get<"mode">()->view() == "TCP Server")) {
        using Dtu = service::entities::EdgeDtuEntity;
        const auto config = ruvia::pg_column<Dtu, "config">();
        auto channels = tx.repository<Dtu>().query_builder();
        channels.where(Dtu::column<"node_id">() == nodeId && config.json_text_equals("enabled", "true"));
        if (transport == "serial") {
            channels.and_where(config.json_text_equals("southMode", "serial") && config.json_text_equals("serialPath", interfaceName));
        } else {
            channels.and_where(config.json_text_equals("southMode", "tcp_server") && config.json_text_equals("southPort", std::to_string(*endpoint.get<"port">())));
        }
        if (co_await channels.get_exists()) {
            co_return service::common::err(kStateConflictErrorCode, "该串口或监听端口已被透传通道占用", 409);
        }
    }
    co_return service::common::Result<void>{};
}

std::string EdgeEndpoint::serialize() const {
    LinkEndpointBody stored{};
    stored.set<"transport">(transport);
    if (transport != "io") {
        stored.set<"interfaceName">(interfaceName);
    }
    if (transport == "serial") {
        stored.set<"baudRate">(endpoint.get<"baudRate">().value_or(9600))
            .set<"dataBits">(endpoint.get<"dataBits">().value_or(8))
            .set<"stopBits">(endpoint.get<"stopBits">().value_or(1))
            .set<"parity">(endpoint.get<"parity">() ? endpoint.get<"parity">()->view() : std::string_view("none"))
            .set<"rs485">(endpoint.get<"rs485">().value_or(false));
    } else if (transport == "tcp") {
        stored.set<"mode">(*endpoint.get<"mode">())
            .set<"ip">(*endpoint.get<"ip">())
            .set<"port">(*endpoint.get<"port">());
    }
    return ruvia::to_json(stored);
}

ruvia::task<std::optional<entities::EndpointMatch>> EdgeEndpoint::find(ruvia::db_transaction& tx, std::string_view deviceId) const {
    const auto existingEndpoint = service::entities::LinkEntity::column<"endpoint">().to_expr();
    auto sameSettings = (service::entities::LinkEntity::column<"protocol">() == protocol);
    auto compareSetting = [&](std::string_view key, std::string_view value, std::string_view fallback = "") {
        sameSettings.and_where((ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(existingEndpoint, key), ruvia::db_expr::value(fallback) }) == value));
    };
    if (transport == "serial") {
        compareSetting("baud_rate", std::to_string(endpoint.get<"baudRate">().value_or(9600)), "9600");
        compareSetting("data_bits", std::to_string(endpoint.get<"dataBits">().value_or(8)), "8");
        compareSetting("stop_bits", std::to_string(endpoint.get<"stopBits">().value_or(1)), "1");
        compareSetting("parity", endpoint.get<"parity">() ? endpoint.get<"parity">()->view() : std::string_view("none"), "none");
        compareSetting("rs485", endpoint.get<"rs485">().value_or(false) ? "true" : "false", "false");
    }
    auto existingBuilder = tx.repository<service::entities::LinkEntity>().query_builder();
    existingBuilder.select({ { "id", sql::text(service::entities::LinkEntity::column<"id">().to_expr()) }, { "same_settings", sameSettings }, service::entities::LinkEntity::column<"protocol">().select() }).where(service::entities::LinkEntity::column<"execution">() == "edge" && service::entities::LinkEntity::column<"edge_node_id">() == nodeId && service::entities::LinkEntity::column<"deleted_at">().is_null());
    const auto endpointColumn = ruvia::pg_column<service::entities::LinkEntity, "endpoint">();
    existingBuilder.and_where(endpointColumn.json_text_equals("transport", transport));
    if (transport != "io") {
        existingBuilder.and_where(endpointColumn.json_text_equals("interface", interfaceName));
    }
    if (transport == "tcp") {
        existingBuilder.and_where(endpointColumn.json_text_equals("mode", endpoint.get<"mode">()->view()))
            .and_where(endpointColumn.json_text_equals("ip", endpoint.get<"ip">()->view()))
            .and_where(endpointColumn.json_text_equals("port", std::to_string(*endpoint.get<"port">())));
    } else if (transport == "io") {
        if (deviceId.empty()) {
            existingBuilder.and_where(ruvia::db_expr::value(false).is_true());
        } else {
            ruvia::db_query device;
            device.select(ruvia::db_expr::value(1)).from(service::entities::DeviceEntity::table_name(), "io_device").where(service::entities::DeviceEntity::column<"id">("io_device").to_expr() == sql::uuid(deviceId)).and_where(service::entities::DeviceEntity::column<"link_id">("io_device") == service::entities::LinkEntity::column<"id">("link"));
            existingBuilder.and_where(ruvia::db_predicate::exists(device));
        }
    }
    co_return co_await existingBuilder.get_first<entities::EndpointMatch>();
}

ruvia::task<service::common::Result<bool>> EdgeEndpoint::activate(ruvia::db_transaction& tx, const entities::EndpointMatch& match, std::string_view deviceId) const {
    const auto& id = match.get<"id">();
    const bool same = match.get<"same_settings">();
    if (!same) {
        auto attachedBuilder = tx.repository<service::entities::DeviceEntity>().query_builder();
        attachedBuilder.select({ { "value0", ruvia::db_expr::value(1) } }).where(service::entities::DeviceEntity::column<"link_id">() == id && service::entities::DeviceEntity::column<"deleted_at">().is_null());
        if (!deviceId.empty() && match.get<"protocol">() == protocol) {
            attachedBuilder.and_where(service::entities::DeviceEntity::column<"id">() != deviceId);
        }
        if (co_await attachedBuilder.get_exists()) {
            co_return service::common::err(kStateConflictErrorCode, "该接口已被设备使用，连接协议及共享串口参数必须一致", 409);
        }
    }
    const auto endpointJson = same ? std::string{} : serialize();
    auto updateBuilder = tx.repository<service::entities::LinkEntity>().update_builder();
    updateBuilder.set(service::entities::LinkEntity::column<"status">().set("enabled")).where(service::entities::LinkEntity::column<"id">() == id);
    if (!same) {
        updateBuilder.set(service::entities::LinkEntity::column<"protocol">().set(protocol)).set(service::entities::LinkEntity::column<"endpoint">().set(ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb))).set(service::entities::LinkEntity::column<"updated_at">().set_now());
    } else {
        updateBuilder.and_where(service::entities::LinkEntity::column<"status">() != "enabled");
    }
    co_return (co_await updateBuilder.execute()).affected_rows() != 0;
}

} // namespace

ruvia::task<service::common::Result<LinkEndpointService::Endpoint>> LinkEndpointService::configure(
    service::middleware::RequestContext& c,
    ruvia::db_transaction& tx,
    const SaveLinkBody& body,
    std::string_view deviceId
) {
    auto nodeId = required(body.get<"edgeNodeId">(), "请选择边缘节点");
    if (!nodeId) {
        co_return service::common::err(std::move(nodeId.error()));
    }
    if (auto valid = service::common::checkUuid(kInvalidRequestErrorCode, *nodeId, "节点 ID 无效"); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    const auto& endpoint = body.get<"endpoint">();
    auto transport = required(endpoint.get<"transport">(), "请选择传输类型");
    if (!transport) {
        co_return service::common::err(std::move(transport.error()));
    }
    std::string interfaceName;
    if (*transport != "io") {
        auto requiredInterface = required(endpoint.get<"interfaceName">(), "请选择接口");
        if (!requiredInterface) {
            co_return service::common::err(std::move(requiredInterface.error()));
        }
        interfaceName = std::move(*requiredInterface);
    }
    const EdgeEndpoint settings{ endpoint, std::move(*nodeId), std::string(body.get<"protocol">().view()), std::move(*transport), std::move(interfaceName) };
    if (auto valid = settings.validate(); !valid) {
        co_return service::common::err(std::move(valid.error()));
    }
    if (auto supported = co_await settings.requireNodeSupport(tx); !supported) {
        co_return service::common::err(std::move(supported.error()));
    }
    if (auto match = co_await settings.find(tx, deviceId)) {
        const auto changed = co_await settings.activate(tx, *match, deviceId);
        if (!changed) {
            co_return service::common::err(changed.error());
        }
        co_return Endpoint{ std::move(*match).take<"id">(), *changed };
    }
    const auto name = body.get<"name">().view();
    auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    auto nameEnd = std::min<std::size_t>(name.size(), 60);
    while (nameEnd < name.size() && nameEnd > 0 && (static_cast<unsigned char>(name[nameEnd]) & 0xc0) == 0x80) {
        --nameEnd;
    }
    service::entities::LinkEntity link;
    link.set<"id">(id)
        .set<"name">(std::string(name.substr(0, nameEnd)) + " [" + id + "]")
        .set<"protocol">(settings.protocol)
        .set<"endpoint">(settings.serialize())
        .set<"status">("enabled")
        .set<"created_by">(c.userId)
        .set<"execution">("edge")
        .set<"edge_node_id">(settings.nodeId);
    (void)co_await tx.repository<service::entities::LinkEntity>().insert(link);
    co_return Endpoint{ std::move(id), true };
}

ruvia::task<bool> LinkEndpointService::retireUnused(
    ruvia::db_transaction& tx,
    std::string_view id
) {
    ruvia::db_query attached;
    attached.select(ruvia::db_expr::value(1)).from(service::entities::DeviceEntity::table_name()).where(service::entities::DeviceEntity::column<"link_id">() == id && service::entities::DeviceEntity::column<"deleted_at">().is_null());
    auto disableBuilder = tx.repository<service::entities::LinkEntity>().update_builder();
    disableBuilder.set(service::entities::LinkEntity::column<"status">().set("disabled")).where(service::entities::LinkEntity::column<"id">() == id && service::entities::LinkEntity::column<"execution">() == "edge" && service::entities::LinkEntity::column<"status">() != "disabled").and_where(ruvia::db_predicate::not_exists(attached));
    co_return (co_await disableBuilder.execute()).affected_rows() != 0;
}

} // namespace service::link
