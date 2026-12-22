#include "service/modules/edge_node/modbus_gateway/modbus_gateway.service.h"

#include <cstdint>
#include <edge.pb.h>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/common/worker/identity.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/edge_node/access/access.service.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/expression.internal.h"
#include "service/modules/edge_node/operations/operations.service.h"

namespace service::edge_node {

namespace module_pb = ::iot::edge::v1;

namespace {

using Type = ruvia::db_data_type;

ruvia::task<module_pb::ModbusGatewayResult> requestGateway(service::middleware::RequestContext& c, std::string_view nodeId, module_pb::ModbusGatewayRequest request) {
    const auto capability = ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"capability">());
    auto node = db(c).repository<entities::EdgeNodeEntity>().query_builder();
    node.select({ entities::EdgeNodeEntity::column<"enrollment_status">().select(), { "gateway", booleanText(ruvia::pg_expr::json_get_text(capability, "modbusGateway")) }, { "config", booleanText(ruvia::pg_expr::json_get_text(capability, "modbusGatewayConfig")) } })
        .where(ruvia::db_expr::column(entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid));
    const auto capabilities = co_await node.get_first<entities::GatewayCapability>();
    if (!capabilities) {
        service::common::fail(17001, "边缘节点不存在", 404);
    }
    if (capabilities->get<"enrollment_status">() != "approved") {
        service::common::fail(17002, "边缘节点尚未批准注册", 409);
    }
    if (!capabilities->get<"gateway">()) {
        service::common::fail(17004, "Modbus 网关远程配置（请升级节点固件）不可用", 409);
    }
    const bool configSupported = capabilities->get<"config">();
    if (request.has_settings()) {
        if (!configSupported) {
            service::common::fail(17004, "Modbus 网关逻辑接口与从站 ID 配置（请升级节点固件）不可用", 409);
        }
        auto network = db(c).repository<entities::EdgeNodeNetworkEntity>().query_builder();
        network.where(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"node_id">()) == ruvia::db_expr::value(nodeId).cast(Type::uuid))
            .and_where(ruvia::db_expr::column(entities::EdgeNodeNetworkEntity::column_name<"name">()) == ruvia::db_expr::value(std::string_view(request.settings().interface_name())).cast(Type::text));
        if (!co_await network.get_exists()) {
            service::common::fail(17003, "监听接口必须是节点已存在的 OpenWrt 逻辑接口", 400);
        }
    }
    if (!co_await redis(c).get(service::message::edge::sessionKey(nodeId))) {
        service::common::fail(17019, "节点当前离线", 409);
    }
    const auto requestId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    std::uint8_t bytes[16]{};
    if (!service::common::uuidBytes(requestId, bytes)) {
        service::common::fail(17025, "网关请求 ID 无效", 500);
    }
    request.set_request_id(EdgeOperationService::binary(bytes, sizeof(bytes)));
    const auto payload = co_await EdgeOperationService::requestNodeResult(c, nodeId, service::message::edge::NodeOperation::ModbusGateway, request, service::message::edge::modbusGatewayResultKey(c.worker_state<std::optional<service::common::WorkerIdentity>>().value().channels, nodeId, requestId));
    if (!payload) {
        service::common::fail(17027, "网关配置请求超时，请重新读取节点配置确认结果", 504);
    }
    module_pb::ModbusGatewayResult result;
    if (!result.ParseFromArray(payload->protobufBytes.data(), static_cast<int>(payload->protobufBytes.size())) || !result.has_settings()) {
        service::common::fail(17026, "网关配置回包解析失败", 502);
    }
    if (!result.success()) {
        service::common::fail(17026, result.message(), 502);
    }
    const auto unitId = result.settings().unit_id();
    if (unitId == 0 && !configSupported) {
        // Legacy firmware has no unit_id field and always listens as Unit ID 1.
        result.mutable_settings()->set_unit_id(1);
    } else if (unitId < 1 || unitId > 247) {
        service::common::fail(17026, "节点返回的 Modbus 网关从站 ID 无效", 502);
    }
    co_return result;
}

} // namespace

ruvia::task<ModbusGatewayBody> ModbusGatewayService::modbusGateway(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayBody* settings) {
    co_await EdgeAccessService::requireNodeAccess(c, nodeId, settings ? "write" : "read");
    module_pb::ModbusGatewayRequest request;
    if (settings) {
        const auto& name = settings->get<"interfaceName">();
        if (!isUciSectionName(name)) {
            service::common::fail(17003, "请选择有效的 OpenWrt 逻辑接口", 400);
        }
        const auto unitId = settings->get<"unitId">();
        if (unitId < 1 || unitId > 247) {
            service::common::fail(17003, "从站 ID 必须在 1 - 247 之间", 400);
        }
        request.mutable_settings()->set_enabled(settings->get<"enabled">());
        request.mutable_settings()->set_port(static_cast<std::uint32_t>(settings->get<"port">()));
        request.mutable_settings()->set_interface_name(name.view().data(), name.view().size());
        request.mutable_settings()->set_unit_id(static_cast<std::uint32_t>(unitId));
    }
    const auto result = co_await requestGateway(c, nodeId, request);
    ModbusGatewayBody output{};
    output.set<"enabled">(result.settings().enabled());
    output.set<"port">(static_cast<std::int64_t>(result.settings().port()));
    output.set<"interfaceName">(result.settings().interface_name());
    output.set<"unitId">(static_cast<std::int64_t>(result.settings().unit_id()));
    co_return output;
}

ruvia::task<void> ModbusGatewayService::reorderModbusGateway(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayOrderBody& body) {
    co_await EdgeAccessService::requireNodeAccess(c, nodeId, "write");
    co_await EdgeAccessService::requireNodeCapability(c, nodeId, "modbusGatewayOrder", "Modbus 网关拖拽排序（请升级节点固件）");
    std::uint8_t digest[32]{};
    if (ruvia::decode_hex(body.get<"expectedDigest">().view(), std::as_writable_bytes(std::span(digest))) != sizeof(digest)) {
        service::common::fail(17020, "映射版本无效", 400);
    }
    std::string addresses;
    std::set<std::int64_t> unique;
    for (const auto& item : body.get<"addresses">()) {
        const auto address = item;
        if (address < 0 || address > 65520 || address % 10 || !unique.insert(address).second) {
            service::common::fail(17020, "排序地址无效或重复", 400);
        }
        addresses.push_back(static_cast<char>(address >> 8));
        addresses.push_back(static_cast<char>(address & 255));
    }
    module_pb::ModbusGatewayRequest request;
    request.mutable_order()->set_expected_digest(EdgeOperationService::binary(digest, sizeof(digest)));
    request.mutable_order()->set_addresses(addresses);
    const auto result = co_await requestGateway(c, nodeId, request);
    if (!result.order_applied()) {
        service::common::fail(17026, "节点未确认应用寄存器排序，请重新读取映射表", 502);
    }
}

ruvia::task<ModbusGatewayPointsDto> ModbusGatewayService::modbusGatewayPoints(service::middleware::RequestContext& c, std::string_view nodeId, const ModbusGatewayPointsQuery& query) {
    co_await EdgeAccessService::requireNodeAccess(c, nodeId, "read");
    const auto page = query.get<"page">();
    const auto pageSize = query.get<"pageSize">();
    module_pb::ModbusGatewayRequest request;
    request.set_include_points(true);
    request.set_offset(static_cast<std::uint32_t>((page - 1) * pageSize));
    request.set_limit(static_cast<std::uint32_t>(pageSize));
    const auto result = co_await requestGateway(c, nodeId, request);
    if (result.offset() != request.offset() || result.points_size() > pageSize) {
        service::common::fail(17026, "节点映射表分页回包无效", 502);
    }
    ModbusGatewayPointsDto output{};
    ruvia::model_boxed_array<ModbusGatewayPointDto> rows{};
    for (const auto& point : result.points()) {
        if (point.device_id().size() != 16) {
            service::common::fail(17026, "节点映射表设备身份无效", 502);
        }
        auto& row = rows.emplace_back();
        row.set<"deviceId">(service::common::uuidText(point.device_id()));
        row.set<"elementId">(point.element_id());
        row.set<"name">(point.name());
        row.set<"unit">(point.unit());
        row.set<"deviceName">(point.device_name());
        row.set<"sourceProtocol">(point.source_protocol());
        row.set<"sourceType">(point.source_type());
        row.set<"hasMapping">(point.has_mapping());
        row.set<"state">(point.state());
        row.set<"value">(point.value());
        row.set<"byteOrder">(point.byte_order());
        row.set<"writable">(point.writable());
        row.set<"sourceAddress">(point.source_address());
        row.set<"registerType">(point.register_type());
        row.set<"valueAddress">(static_cast<std::int64_t>(point.value_address()));
        row.set<"valueWords">(static_cast<std::int64_t>(point.value_words()));
        row.set<"address">(static_cast<std::int64_t>(point.address()));
        row.set<"words">(static_cast<std::int64_t>(point.words()));
        row.set<"valueType">(static_cast<std::int64_t>(point.value_type()));
        row.set<"quality">(static_cast<std::int64_t>(point.quality()));
        row.set<"observedAtMs">(static_cast<std::int64_t>(point.observed_at_ms()));
    }
    output.set<"list">(std::move(rows));
    output.set<"total">(static_cast<std::int64_t>(result.total()));
    output.set<"page">(page);
    output.set<"pageSize">(pageSize);
    output.set<"mappingDigest">(ruvia::encode_lower_hex(result.mapping_digest()));
    output.set<"orderSupported">(result.order_supported());
    co_return output;
}

} // namespace service::edge_node
