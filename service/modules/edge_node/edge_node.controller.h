#pragma once

#include <chrono>
#include <exception>
#include <optional>
#include <string_view>
#include <utility>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/middleware/auth.h"
#include "service/middleware/live/live.stream.h"
#include "service/middleware/permission.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/debug/debug.service.h"
#include "service/modules/edge_node/debug/sessions/sessions.service.h"
#include "service/modules/edge_node/dtu/dtu.service.h"
#include "service/modules/edge_node/edge_node.service.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/modules/edge_node/firmware/firmware.service.h"
#include "service/modules/edge_node/group/group.service.h"
#include "service/modules/edge_node/inventory/inventory.service.h"
#include "service/modules/edge_node/io/io.service.h"
#include "service/modules/edge_node/live/live.query.h"
#include "service/modules/edge_node/logs/logs.service.h"
#include "service/modules/edge_node/modbus_gateway/modbus_gateway.service.h"
#include "service/modules/edge_node/network/network.service.h"

namespace service::edge_node {

class EdgeController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/edge-nodes")
    RUVIA_ROUTES_BEGIN(EdgeController)
    const auto options = ruvia::websocket_route_config{ .lifecycle_ = {
                                                            .heartbeat_ = { .ping_interval_ = std::chrono::seconds(30), .pong_timeout_ = std::chrono::seconds(15) },
                                                            .close_handshake_timeout_ = std::chrono::seconds(5) } };
    RUVIA_GET_WS("/debug", debugConnection, options);
    RUVIA_ROUTES_END

  private:
    using Registry = service::edge_node::debug::EventRegistry<service::edge_node::debug::EventContext>;

    static void registerDebugOperations(Registry& registry) {
        using service::edge_node::debug::invokeStaticEvent;
        registry.add("edge.debug.authenticate", nullptr, &invokeStaticEvent<&DebugService::authenticateDebugConnection, DebugAuthenticationBody>, { .authenticated = false });
        registry.add("edge.serial.open", nullptr, &invokeStaticEvent<&DebugSessionService::openSerial, NodeSerialOpenInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.serial.command", nullptr, &invokeStaticEvent<&DebugSessionService::sendSerialCommand, NodeSerialCommandInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.serial.events.subscribe", nullptr, &invokeStaticEvent<&DebugSessionService::serialEvents, NodeSerialSessionInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.serial.close", nullptr, &invokeStaticEvent<&DebugSessionService::closeSerial, NodeSerialSessionInput>);
        registry.add("edge.terminal.open", nullptr, &invokeStaticEvent<&DebugSessionService::openTerminal, TerminalOpenInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.events.subscribe", nullptr, &invokeStaticEvent<&DebugSessionService::terminalEvents, TerminalSessionInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.write", nullptr, &invokeStaticEvent<&DebugSessionService::writeTerminal, TerminalWriteInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.resize", nullptr, &invokeStaticEvent<&DebugSessionService::resizeTerminal, TerminalResizeInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.keepalive", nullptr, &invokeStaticEvent<&DebugSessionService::keepTerminalAlive, TerminalSessionInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.output.ack", nullptr, &invokeStaticEvent<&DebugSessionService::acknowledgeTerminalOutput, TerminalAckInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.close", nullptr, &invokeStaticEvent<&DebugSessionService::closeTerminal, TerminalSessionInput>);
    }

    ruvia::task<void> debugConnection(ruvia::upgraded_context& context, ruvia::websocket& socket) {
        Registry registry;
        registerDebugOperations(registry);
        registry.seal();
        DebugConnection session(context, socket, registry);
        co_await session.run();
    }
};

class EdgeManagementController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/edge-nodes", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(EdgeManagementController)
    RUVIA_GET("/events", pageEvents, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::query_model<EdgeEventsQuery>, ruvia::query_model<LogsQuery>);
    RUVIA_PUT("/events/:sessionId", updateEventsScope, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<EdgeSessionParams>, ruvia::json_body<EdgeEventsScopeBody>);
    RUVIA_GET("/", list, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::query_model<EdgeListQuery>);
    RUVIA_PUT("/order", reorderNodes, service::middleware::PermissionMiddleware<"iot:edge:edit">, ruvia::json_body<ReorderNodesBody>);
    RUVIA_GET("/:id", detail, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<EdgeIdParams>);
    RUVIA_GET("/groups", groups, service::middleware::PermissionMiddleware<"iot:edge:query">);
    RUVIA_POST("/groups", createGroup, service::middleware::PermissionMiddleware<"iot:edge:edit">, ruvia::json_body<EdgeGroupBody>);
    RUVIA_PUT("/groups/:id", updateGroup, service::middleware::PermissionMiddleware<"iot:edge:edit">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<EdgeGroupBody>);
    RUVIA_DELETE("/groups/:id", removeGroup, service::middleware::PermissionMiddleware<"iot:edge:edit">, ruvia::path_model<EdgeIdParams>);
    RUVIA_PUT("/:id/enrollment", enrollment, service::middleware::PermissionMiddleware<"iot:edge:edit">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<EnrollmentBody>);
    RUVIA_DELETE("/:id", removeEnrollment, service::middleware::PermissionMiddleware<"iot:edge:edit">, ruvia::path_model<EdgeIdParams>);
    RUVIA_PUT("/:id/name", renameNode, service::middleware::PermissionMiddleware<"iot:edge:edit">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<NodeNameBody>);
    RUVIA_PUT("/:id/group", setNodeGroup, service::middleware::PermissionMiddleware<"iot:edge:edit">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<NodeGroupBody>);
    RUVIA_POST("/:id/network", network, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<NetworkBody>);
    RUVIA_GET("/:id/io", ioState, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<EdgeIdParams>);
    RUVIA_POST("/:id/io", controlIo, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<IoControlBody>);
    RUVIA_GET("/:id/dtu", dtuChannels, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<EdgeIdParams>);
    RUVIA_PUT("/:id/dtu", saveDtuChannel, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<DtuChannelBody>);
    RUVIA_DELETE("/:id/dtu/:channelId", deleteDtuChannel, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<DtuChannelParams>);
    RUVIA_POST("/:id/sync", sync, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<EdgeIdParams>);
    RUVIA_POST("/:id/firmware", uploadFirmware, service::middleware::PermissionMiddleware<"iot:edge:firmware">, ruvia::path_model<EdgeIdParams>, ruvia::query_model<FirmwareUploadBody>);
    RUVIA_POST("/:id/firmware/reuse", reuseFirmware, service::middleware::PermissionMiddleware<"iot:edge:firmware">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<FirmwareReuseBody>);
    RUVIA_POST("/:id/logs/capture", captureLogs, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<EdgeIdParams>);
    RUVIA_PUT("/:id/logs/level", logLevel, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<LogLevelBody>);
    RUVIA_GET("/:id/modbus-gateway/points", modbusGatewayPoints, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<EdgeIdParams>, ruvia::query_model<ModbusGatewayPointsQuery>);
    RUVIA_GET("/:id/modbus-gateway", modbusGateway, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<EdgeIdParams>);
    RUVIA_POST("/:id/modbus-gateway/order", reorderModbusGateway, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<ModbusGatewayOrderBody>);
    RUVIA_PUT("/:id/modbus-gateway", configureModbusGateway, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<ModbusGatewayBody>);
    RUVIA_ROUTES_END
  private:
    static std::optional<std::string_view> text(const std::optional<ruvia::model_string>& value) {
        return value ? std::optional<std::string_view>(value->view()) : std::nullopt;
    }

    ruvia::task<ruvia::http_response> ioState(ruvia::context& c, const EdgeIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await IoService::ioState(request, params.get<"id">().view());
        co_return c.json(service::common::ok<IoStateResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> controlIo(ruvia::context& c, const EdgeIdParams& params, const IoControlBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await IoService::controlIo(request, params.get<"id">().view(), body);
        co_return c.json(service::common::ok<IoControlResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> modbusGatewayPoints(ruvia::context& c, const EdgeIdParams& params, const ModbusGatewayPointsQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await ModbusGatewayService::modbusGatewayPoints(request, params.get<"id">().view(), query);
        co_return c.json(service::common::ok<ModbusGatewayPointsResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> modbusGateway(ruvia::context& c, const EdgeIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await ModbusGatewayService::modbusGateway(request, params.get<"id">().view());
        co_return c.json(service::common::ok<ModbusGatewayResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> configureModbusGateway(ruvia::context& c, const EdgeIdParams& params, const ModbusGatewayBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await ModbusGatewayService::modbusGateway(request, params.get<"id">().view(), &body);
        co_return c.json(service::common::ok<ModbusGatewayResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> reorderModbusGateway(ruvia::context& c, const EdgeIdParams& params, const ModbusGatewayOrderBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await ModbusGatewayService::reorderModbusGateway(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> updateEventsScope(ruvia::context& c, const EdgeSessionParams& params, const EdgeEventsScopeBody& body) {
        const auto userId = service::middleware::requireAuth(c).userId;
        EdgeLiveQuery::validateScope(body);
        co_await service::middleware::updateLiveScope(c, { params.get<"sessionId">().view(), userId, "edge" }, body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<void> pageEvents(ruvia::context& c, const EdgeEventsQuery& scope, const LogsQuery& logsQuery) {
        EdgeLiveQuery query;
        auto channels = query.initialChannels(scope, logsQuery);
        const auto sessionId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
        co_await service::middleware::serveLiveDynamic(
            service::middleware::EventStreamRequest{ c },
            service::middleware::requireAuth(c).userId,
            sessionId,
            "edge",
            EdgeLiveQuery::topics(),
            std::move(channels),
            [&query](ruvia::context&, std::string_view scopeJson) {
                return query.resolve(scopeJson);
            },
            [&c] {
                (void)service::middleware::requireAuth(c);
            }
        );
    }

    ruvia::task<ruvia::http_response> list(ruvia::context& c, const EdgeListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await EdgeInventoryService::list(request, query.get<"page">(), query.get<"pageSize">(), text(query.get<"keyword">()), text(query.get<"status">()), text(query.get<"groupId">()));
        co_return c.json(service::common::ok<EdgePageResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> detail(ruvia::context& c, const EdgeIdParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await EdgeInventoryService::detail(request, body.get<"id">().view());
        co_return c.json(service::common::ok<EdgeNodeResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> groups(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<EdgeGroupsResponse>(co_await EdgeGroupService::groups(request)));
    }

    ruvia::task<ruvia::http_response> createGroup(ruvia::context& c, const EdgeGroupBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeGroupService::createGroup(request, body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> updateGroup(ruvia::context& c, const EdgeIdParams& params, const EdgeGroupBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeGroupService::updateGroup(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> removeGroup(ruvia::context& c, const EdgeIdParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeGroupService::removeGroup(request, body.get<"id">().view());
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> enrollment(ruvia::context& c, const EdgeIdParams& params, const EnrollmentBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeNodeService::setEnrollment(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> removeEnrollment(ruvia::context& c, const EdgeIdParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeNodeService::removeEnrollment(request, body.get<"id">().view());
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> reorderNodes(ruvia::context& c, const ReorderNodesBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeNodeService::reorderNodes(request, body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> renameNode(ruvia::context& c, const EdgeIdParams& params, const NodeNameBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeNodeService::renameNode(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> setNodeGroup(ruvia::context& c, const EdgeIdParams& params, const NodeGroupBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeGroupService::setNodeGroup(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> network(ruvia::context& c, const EdgeIdParams& params, const NetworkBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await NetworkService::queueNetwork(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> dtuChannels(ruvia::context& c, const EdgeIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await DtuService::dtuChannels(request, params.get<"id">().view())));
    }

    ruvia::task<ruvia::http_response> saveDtuChannel(ruvia::context& c, const EdgeIdParams& params, const DtuChannelBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DtuService::saveDtuChannel(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> deleteDtuChannel(ruvia::context& c, const DtuChannelParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DtuService::deleteDtuChannel(request, body.get<"id">().view(), body.get<"channelId">().view());
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> sync(ruvia::context& c, const EdgeIdParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeNodeService::syncNode(request, body.get<"id">().view());
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> reuseFirmware(ruvia::context& c, const EdgeIdParams& params, const FirmwareReuseBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto id = params.get<"id">().view();
        FirmwareReuseResult result{};
        result.set<"reused">(co_await FirmwareService::reuseFirmware(request, id, body));
        co_return c.json(result);
    }

    ruvia::task<ruvia::http_response> uploadFirmware(ruvia::context& c, const EdgeIdParams& params, const FirmwareUploadBody& configuration) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (c.request().header("Content-Type").value_or("") != "application/octet-stream") {
            service::common::fail(17015, "固件上传需要 application/octet-stream", 415);
        }
        const auto id = params.get<"id">().view();
        try {
            co_await FirmwareService::uploadFirmware(request, id, configuration);
        } catch (const service::common::HttpError&) {
            throw;
        } catch (const std::exception& error) {
            // 业务错误已映射为 http_error；其余异常以 500 返回，在请求边界记录原因。
            LOG_ERROR << "edge firmware upload failed: node_id=" << id << " error=" << error.what();
            throw;
        }
        co_return c.json(service::common::operation("固件已上传，刷写任务已下发"));
    }

    ruvia::task<ruvia::http_response> captureLogs(ruvia::context& c, const EdgeIdParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LogService::capture(request, body.get<"id">().view());
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> logLevel(ruvia::context& c, const EdgeIdParams& params, const LogLevelBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LogService::setLogLevel(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }
};

} // namespace service::edge_node
