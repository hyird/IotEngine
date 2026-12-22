#include "service/modules/link/endpoint/endpoint.service.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <optional>
#include <utility>

#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/edge_node/edge_node.tables.entity.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.error.h"
#include "service/modules/link/link.internal.h"
#include "service/utils/json.h"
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

    void validate() const;
    ruvia::task<void> requireNodeSupport(ruvia::db_transaction& tx) const;
    std::string serialize() const;
    ruvia::task<std::optional<entities::EndpointMatch>> find(ruvia::db_transaction& tx, std::string_view deviceId) const;
    ruvia::task<void> activate(ruvia::db_transaction& tx, const entities::EndpointMatch& match, std::string_view deviceId) const;
};

void EdgeEndpoint::validate() const {
    if (protocol == "ExternalIO" || transport == "io") {
        if (protocol != "ExternalIO" || transport != "io" || endpoint.get<"interfaceName">() || endpoint.get<"mode">() || endpoint.get<"ip">() || endpoint.get<"port">() || endpoint.get<"targets">() || endpoint.get<"baudRate">() || endpoint.get<"dataBits">() || endpoint.get<"stopBits">() || endpoint.get<"parity">() || endpoint.get<"rs485">()) {
            service::common::fail(kInvalidRequestErrorCode, "独立外部 IO 不使用网络或串口参数", 400);
        }
        return;
    }
    if (interfaceName.size() > 96) {
        service::common::fail(kInvalidRequestErrorCode, "接口名称过长", 400);
    }
    if (transport == "serial") {
        if (protocol == "S7" || protocol == "MC" || protocol == "FINS") {
            service::common::fail(kInvalidRequestErrorCode, "所选 PLC 协议仅支持 TCP", 400);
        }
        const auto baud = endpoint.get<"baudRate">().value_or(9600);
        const auto bits = endpoint.get<"dataBits">().value_or(8);
        const auto stops = endpoint.get<"stopBits">().value_or(1);
        const auto parity = endpoint.get<"parity">() ? endpoint.get<"parity">()->view() : std::string_view("none");
        if (baud < 300 || baud > 4000000 || bits < 5 || bits > 8 || stops < 1 || stops > 2 ||
            (parity != "none" && parity != "odd" && parity != "even")) {
            service::common::fail(kInvalidRequestErrorCode, "串口参数无效", 400);
        }
    } else if (transport == "tcp") {
        const auto mode = required(endpoint.get<"mode">(), "请选择 TCP 模式");
        const auto ip = required(endpoint.get<"ip">(), "请输入 IP 地址");
        const auto port = endpoint.get<"port">().value_or(0);
        if (!service::utils::network::parseIpv4(ip) || port < 1 || port > 65535 || (mode != "TCP Client" && mode != "TCP Server")) {
            service::common::fail(kInvalidRequestErrorCode, "TCP 参数无效", 400);
        }
    } else {
        service::common::fail(kInvalidRequestErrorCode, "传输类型无效", 400);
    }
}

ruvia::task<void> EdgeEndpoint::requireNodeSupport(ruvia::db_transaction& tx) const {
    using Node = service::edge_node::entities::EdgeNodeEntity;
    auto nodeQueryBuilder = tx.repository<Node>().query_builder();
    nodeQueryBuilder.where(Node::column<"id">() == nodeId && Node::column<"enrollment_status">() == "approved")
        .and_where(ruvia::pg_column<Node, "capability">().json_text_equals("deviceConfig", "true"));
    if (protocol == "MC" || protocol == "FINS" || protocol == "DLT645" || protocol == "ExternalIO") {
        nodeQueryBuilder.and_where(ruvia::pg_expr::json_has_key(ruvia::pg_expr::json_get(Node::column<"capability">().to_expr(), "protocols"), protocol));
    }
    if (!co_await nodeQueryBuilder.get_exists()) {
        service::common::fail(kInvalidRequestErrorCode, "节点未批准或不支持采集配置", 400);
    }
    if (transport == "serial") {
        auto serialQueryBuilder = tx.repository<service::edge_node::entities::EdgeNodeSerialEntity>().query_builder();
        serialQueryBuilder.select({ { "value0", sql::integer(1) } }).where(service::edge_node::entities::EdgeNodeSerialEntity::column<"node_id">().to_expr() == sql::uuid(nodeId)).and_where(service::edge_node::entities::EdgeNodeSerialEntity::column<"path">().to_expr() == interfaceName).and_where(service::edge_node::entities::EdgeNodeSerialEntity::column<"available">().is_true());
        if (!co_await serialQueryBuilder.get_exists()) {
            service::common::fail(kStateConflictErrorCode, "所选串口不存在或当前不可用", 409);
        }
    } else if (transport == "tcp") {
        auto networkQueryBuilder = tx.repository<service::edge_node::entities::EdgeNodeInterfaceEntity>().query_builder();
        networkQueryBuilder.select({ service::edge_node::entities::EdgeNodeInterfaceEntity::column<"ipv4">().select() }).where(service::edge_node::entities::EdgeNodeInterfaceEntity::column<"node_id">().to_expr() == sql::uuid(nodeId)).and_where(service::edge_node::entities::EdgeNodeInterfaceEntity::column<"name">().to_expr() == interfaceName).and_where(ruvia::db_expr::coalesce({ service::edge_node::entities::EdgeNodeInterfaceEntity::column<"ipv4">().to_expr(), ruvia::db_expr::value("") }) != "");
        const auto network = co_await networkQueryBuilder.get_scalar<std::string>();
        if (!network) {
            service::common::fail(kStateConflictErrorCode, "所选网口不存在或未上报 IPv4", 409);
        }
        const auto mode = endpoint.get<"mode">()->view();
        const auto ip = endpoint.get<"ip">()->view();
        if ((protocol == "S7" && mode != "TCP Client") || (protocol == "SL651" && mode != "TCP Server")) {
            service::common::fail(kInvalidRequestErrorCode, "协议不支持所选 TCP 模式", 400);
        }
        if (mode == "TCP Server" && ip != "0.0.0.0" && ip != *network) {
            service::common::fail(kInvalidRequestErrorCode, "监听地址必须是所选网口地址", 400);
        }
    }
}

std::string EdgeEndpoint::serialize() const {
    std::string endpointJson = "{\"transport\":\"";
    service::utils::appendJsonEscaped(endpointJson, transport);
    endpointJson += '"';
    if (transport != "io") {
        endpointJson += ",\"interface\":\"";
        service::utils::appendJsonEscaped(endpointJson, interfaceName);
        endpointJson += '"';
    }
    if (transport == "serial") {
        endpointJson += ",\"baud_rate\":" + std::to_string(endpoint.get<"baudRate">().value_or(9600));
        endpointJson += ",\"data_bits\":" + std::to_string(endpoint.get<"dataBits">().value_or(8));
        endpointJson += ",\"stop_bits\":" + std::to_string(endpoint.get<"stopBits">().value_or(1));
        endpointJson += ",\"parity\":\"";
        service::utils::appendJsonEscaped(endpointJson, endpoint.get<"parity">() ? endpoint.get<"parity">()->view() : std::string_view("none"));
        endpointJson += endpoint.get<"rs485">().value_or(false) ? "\",\"rs485\":true" : "\",\"rs485\":false";
    } else if (transport == "tcp") {
        endpointJson += ",\"mode\":\"";
        service::utils::appendJsonEscaped(endpointJson, endpoint.get<"mode">()->view());
        endpointJson += "\",\"ip\":\"";
        service::utils::appendJsonEscaped(endpointJson, endpoint.get<"ip">()->view());
        endpointJson += "\",\"port\":" + std::to_string(*endpoint.get<"port">());
    }
    endpointJson += '}';
    return endpointJson;
}

ruvia::task<std::optional<entities::EndpointMatch>> EdgeEndpoint::find(ruvia::db_transaction& tx, std::string_view deviceId) const {
    auto nodeLockBuilder = tx.repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
    nodeLockBuilder.select({ service::edge_node::entities::EdgeNodeEntity::column<"id">().select() }).where(service::edge_node::entities::EdgeNodeEntity::column<"id">().to_expr() == sql::uuid(nodeId));
    nodeLockBuilder.lock({ .mode_ = ruvia::db_row_lock::update });
    (void)co_await nodeLockBuilder.get_scalar<std::string>();
    const auto existingEndpoint = entities::LinkEntity::column<"endpoint">().to_expr();
    auto sameSettings = (entities::LinkEntity::column<"protocol">() == protocol);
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
    auto existingBuilder = tx.repository<entities::LinkEntity>().query_builder();
    existingBuilder.select({ { "id", sql::text(entities::LinkEntity::column<"id">().to_expr()) }, { "same_settings", sameSettings }, entities::LinkEntity::column<"protocol">().select() }).where(entities::LinkEntity::column<"execution">() == "edge" && entities::LinkEntity::column<"edge_node_id">() == nodeId && entities::LinkEntity::column<"deleted_at">().is_null());
    const auto endpointColumn = ruvia::pg_column<entities::LinkEntity, "endpoint">();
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
            device.select(ruvia::db_expr::value(1)).from(service::device::entities::DeviceEntity::table_name(), "io_device").where(service::device::entities::DeviceEntity::column<"id">("io_device").to_expr() == sql::uuid(deviceId)).and_where(service::device::entities::DeviceEntity::column<"link_id">("io_device") == entities::LinkEntity::column<"id">("link"));
            existingBuilder.and_where(ruvia::db_predicate::exists(device));
        }
    }
    co_return co_await existingBuilder.get_first<entities::EndpointMatch>();
}

ruvia::task<void> EdgeEndpoint::activate(ruvia::db_transaction& tx, const entities::EndpointMatch& match, std::string_view deviceId) const {
    const auto& id = match.get<"id">();
    const bool same = match.get<"same_settings">();
    if (!same) {
        auto attachedBuilder = tx.repository<service::device::entities::DeviceEntity>().query_builder();
        attachedBuilder.select({ { "value0", ruvia::db_expr::value(1) } }).where(service::device::entities::DeviceEntity::column<"link_id">() == id && service::device::entities::DeviceEntity::column<"deleted_at">().is_null());
        if (!deviceId.empty() && match.get<"protocol">() == protocol) {
            attachedBuilder.and_where(service::device::entities::DeviceEntity::column<"id">() != deviceId);
        }
        if (co_await attachedBuilder.get_exists()) {
            service::common::fail(kStateConflictErrorCode, "该接口已被设备使用，连接协议及共享串口参数必须一致", 409);
        }
    }
    const auto endpointJson = same ? std::string{} : serialize();
    auto updateBuilder = tx.repository<entities::LinkEntity>().update_builder();
    updateBuilder.set(entities::LinkEntity::column<"status">().set("enabled")).where(entities::LinkEntity::column<"id">() == id);
    if (!same) {
        updateBuilder.set(entities::LinkEntity::column<"protocol">().set(protocol)).set(entities::LinkEntity::column<"endpoint">().set(ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb))).set(entities::LinkEntity::column<"updated_at">().set_now());
    } else {
        updateBuilder.and_where(entities::LinkEntity::column<"status">() != "enabled");
    }
    (void)co_await updateBuilder.execute();
}

} // namespace

ruvia::task<std::string> LinkEndpointService::configure(
    service::middleware::RequestContext& c,
    ruvia::db_transaction& tx,
    const SaveLinkBody& body,
    std::string_view deviceId
) {
    auto nodeId = required(body.get<"edgeNodeId">(), "请选择边缘节点");
    service::common::requireUuid(kInvalidRequestErrorCode, nodeId, "节点 ID 无效");
    const auto& endpoint = body.get<"endpoint">();
    auto transport = required(endpoint.get<"transport">(), "请选择传输类型");
    auto interfaceName = transport == "io" ? std::string{} : required(endpoint.get<"interfaceName">(), "请选择接口");
    const EdgeEndpoint settings{ endpoint, std::move(nodeId), std::string(body.get<"protocol">().view()), std::move(transport), std::move(interfaceName) };
    settings.validate();
    co_await settings.requireNodeSupport(tx);
    if (const auto match = co_await settings.find(tx, deviceId)) {
        co_await settings.activate(tx, *match, deviceId);
        co_return match->get<"id">();
    }
    const auto name = body.get<"name">().view();
    const auto endpointJson = settings.serialize();
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    auto nameEnd = std::min<std::size_t>(name.size(), 60);
    while (nameEnd < name.size() && nameEnd > 0 && (static_cast<unsigned char>(name[nameEnd]) & 0xc0) == 0x80) {
        --nameEnd;
    }
    const auto endpointName = std::string(name.substr(0, nameEnd)) + " [" + id + "]";
    const std::array<std::string_view, 8> queryColumns{ entities::LinkEntity::column_name<"id">(), entities::LinkEntity::column_name<"name">(), entities::LinkEntity::column_name<"protocol">(), entities::LinkEntity::column_name<"endpoint">(), entities::LinkEntity::column_name<"status">(), entities::LinkEntity::column_name<"created_by">(), entities::LinkEntity::column_name<"execution">(), entities::LinkEntity::column_name<"edge_node_id">() };
    auto queryBuilder = tx.repository<entities::LinkEntity>().insert_builder();
    ruvia::db_values_builder queryValues(queryColumns);
    queryValues.row({ sql::uuid(id), ruvia::db_expr::value(endpointName), ruvia::db_expr::value(settings.protocol), ruvia::db_expr::value(endpointJson).cast(ruvia::db_data_type::jsonb), ruvia::db_expr::value("enabled"), sql::uuid(c.userId), ruvia::db_expr::value("edge"), sql::uuid(settings.nodeId) });
    queryBuilder.insert_from(queryColumns, queryValues.query());
    (void)co_await queryBuilder.execute();
    co_return id;
}

ruvia::task<void> LinkEndpointService::retireUnused(
    ruvia::db_transaction& tx,
    std::string_view id
) {
    ruvia::db_query attached;
    attached.select(ruvia::db_expr::value(1)).from(service::device::entities::DeviceEntity::table_name()).where(service::device::entities::DeviceEntity::column<"link_id">() == id && service::device::entities::DeviceEntity::column<"deleted_at">().is_null());
    auto disableBuilder = tx.repository<entities::LinkEntity>().update_builder();
    disableBuilder.set(entities::LinkEntity::column<"status">().set("disabled")).where(entities::LinkEntity::column<"id">() == id && entities::LinkEntity::column<"execution">() == "edge" && entities::LinkEntity::column<"status">() != "disabled").and_where(ruvia::db_predicate::not_exists(attached));
    (void)co_await disableBuilder.execute();
}

} // namespace service::link
