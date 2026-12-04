#pragma once

#include <ruvia/model_binding.h>
#include <chrono>
#include <ruvia/controller.h>
#include <filesystem>
#include <memory>
#include <ruvia/model_json.h>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "service/common/http.h"
#include "service/common/message_edge.h"
#include "service/common/message_live.h"
#include "service/middleware/auth.h"
#include "service/middleware/live.h"
#include "service/middleware/permission.h"
#include "service/middleware/request_context.h"
#include "service/modules/edge_node/edge_node.service.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/utils/log.h"
#include "service/utils/uuid.h"

namespace service::edge_node {

class EdgeController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/edge")
    RUVIA_ROUTES_BEGIN(EdgeController)
    const auto options = ruvia::websocket_route_config{ .lifecycle_ = {
                                                            .heartbeat_ = { .ping_interval_ = std::chrono::seconds(30), .pong_timeout_ = std::chrono::seconds(15) },
                                                            .close_handshake_timeout_ = std::chrono::seconds(5) } };
    RUVIA_GET_WS("/debug", debugConnection, options);
    RUVIA_ROUTES_END

  private:
    using Registry = service::edge_node::debug::EventRegistry<service::edge_node::debug::EventContext>;

    static void registerDebugOperations(Registry& registry) {
        using service::edge_node::debug::invokeEvent;
        auto* handlers = &EdgeService::instance();
        registry.add("edge.debug.authenticate", handlers, &invokeEvent<EdgeService, &EdgeService::authenticateDebugConnection, DebugAuthenticationBody>, { .authenticated = false });
        registry.add("edge.serial.open", handlers, &invokeEvent<EdgeService, &EdgeService::openSerial, NodeSerialOpenInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.serial.command", handlers, &invokeEvent<EdgeService, &EdgeService::sendSerialCommand, NodeSerialCommandInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.serial.events.subscribe", handlers, &invokeEvent<EdgeService, &EdgeService::serialEvents, NodeSerialSessionInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.serial.close", handlers, &invokeEvent<EdgeService, &EdgeService::closeSerial, NodeSerialSessionInput>);
        registry.add("edge.terminal.open", handlers, &invokeEvent<EdgeService, &EdgeService::openTerminal, TerminalOpenInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.events.subscribe", handlers, &invokeEvent<EdgeService, &EdgeService::terminalEvents, TerminalSessionInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.write", handlers, &invokeEvent<EdgeService, &EdgeService::writeTerminal, TerminalWriteInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.resize", handlers, &invokeEvent<EdgeService, &EdgeService::resizeTerminal, TerminalResizeInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.keepalive", handlers, &invokeEvent<EdgeService, &EdgeService::keepTerminalAlive, TerminalSessionInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.output.ack", handlers, &invokeEvent<EdgeService, &EdgeService::acknowledgeTerminalOutput, TerminalAckInput>, { .permission = "iot:edge:terminal" });
        registry.add("edge.terminal.close", handlers, &invokeEvent<EdgeService, &EdgeService::closeTerminal, TerminalSessionInput>);
    }

    ruvia::task<void> debugConnection(ruvia::context& context) {
        Registry registry;
        registerDebugOperations(registry);
        registry.seal();
        DebugConnection session(context, registry);
        co_await session.run();
    }
};

class EdgeManagementController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/edge", service::middleware::AuthMiddleware)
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
    RUVIA_POST("/:id/firmware", uploadFirmware, service::middleware::PermissionMiddleware<"iot:edge:firmware">, ruvia::path_model<EdgeIdParams>, ruvia::query_model<FirmwareUploadBody>, ruvia::stream_body);
    RUVIA_POST("/:id/firmware/reuse", reuseFirmware, service::middleware::PermissionMiddleware<"iot:edge:firmware">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<FirmwareReuseBody>);
    RUVIA_POST("/:id/logs/capture", captureLogs, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<EdgeIdParams>);
    RUVIA_PUT("/:id/logs/level", logLevel, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<LogLevelBody>);
    RUVIA_GET("/:id/modbus-gateway/points", modbusGatewayPoints, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<EdgeIdParams>, ruvia::query_model<ModbusGatewayPointsQuery>);
    RUVIA_GET("/:id/modbus-gateway", modbusGateway, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<EdgeIdParams>);
    RUVIA_POST("/:id/modbus-gateway/order", reorderModbusGateway, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<ModbusGatewayOrderBody>);
    RUVIA_PUT("/:id/modbus-gateway", configureModbusGateway, service::middleware::PermissionMiddleware<"iot:edge:config">, ruvia::path_model<EdgeIdParams>, ruvia::json_body<ModbusGatewayBody>);
    RUVIA_ROUTES_END
  private:
    static std::optional<std::string_view> text(const std::optional<ruvia::string>& value) {
        return value ? std::optional<std::string_view>(value->view()) : std::nullopt;
    }

    // True when `topic` changed as a whole or for entity `id`.
    static bool touches(const service::message::live::ChangeSet& changes, std::string_view topic, std::string_view id) {
        const auto* ids = changes.find(topic);
        return ids && (!*ids || (*ids)->contains(id));
    }

    static bool touchesAny(const service::message::live::ChangeSet::Ids& changed, const service::message::live::ChangeSet::Ids& shown) {
        for (const auto& id : changed) {
            if (shown.contains(id)) {
                return true;
            }
        }
        return false;
    }

    // Inventory rows in snapshot shape; records nodes shown with VPN routes.
    static std::vector<service::middleware::LiveCollection::Row> nodeRows(const ruvia::boxed_array<EdgeNodeDto>& nodes, service::message::live::ChangeSet::Ids& vpnNodes) {
        std::vector<service::middleware::LiveCollection::Row> rows;
        for (const auto& node : nodes) {
            std::string id(node.get<"id">()->view());
            const auto& cidrs = node.get<"vpnVirtualCidrs">();
            if (cidrs && cidrs->begin() != cidrs->end()) {
                vpnNodes.insert(id);
            } else {
                vpnNodes.erase(id);
            }
            rows.push_back({ std::move(id), service::middleware::modelJson(node) });
        }
        return rows;
    }

    ruvia::task<ruvia::http_response> ioState(ruvia::context& c, const EdgeIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await EdgeService::instance().ioState(request, params.get<"id">().view());
        co_return c.json(service::common::ok<IoStateResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> controlIo(ruvia::context& c, const EdgeIdParams& params, const IoControlBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await EdgeService::instance().controlIo(request, params.get<"id">().view(), body);
        co_return c.json(service::common::ok<IoControlResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> modbusGatewayPoints(ruvia::context& c, const EdgeIdParams& params, const ModbusGatewayPointsQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await EdgeService::instance().modbusGatewayPoints(request, params.get<"id">().view(), query);
        co_return c.json(service::common::ok<ModbusGatewayPointsResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> modbusGateway(ruvia::context& c, const EdgeIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await EdgeService::instance().modbusGateway(request, params.get<"id">().view());
        co_return c.json(service::common::ok<ModbusGatewayResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> configureModbusGateway(ruvia::context& c, const EdgeIdParams& params, const ModbusGatewayBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await EdgeService::instance().modbusGateway(request, params.get<"id">().view(), &body);
        co_return c.json(service::common::ok<ModbusGatewayResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> reorderModbusGateway(ruvia::context& c, const EdgeIdParams& params, const ModbusGatewayOrderBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().reorderModbusGateway(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    struct EdgeInventoryState final {
        service::middleware::LiveCollection collection;
        service::message::live::ChangeSet::Ids vpnNodes;
    };

    struct EdgeLogsScope final {
        std::int64_t limit = 48;
        std::optional<std::string> level;
        std::optional<std::string> source;
    };

    static std::vector<service::middleware::LiveChannel> buildEdgeChannels(
        std::shared_ptr<EdgeInventoryState> inventory,
        std::optional<std::string> nodeId,
        bool ioEnabled,
        bool dtuEnabled,
        bool logsEnabled,
        bool vpnEnabled,
        EdgeLogsScope logsScope
    ) {
        namespace topic = service::message::live::topic;
        auto nodes = [inventory](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
            co_await service::middleware::authPort(request).requirePermission(request, request.userId, "iot:edge:query");
            const auto all = co_await EdgeService::instance().inventory(request);
            inventory->vpnNodes.clear();
            const auto rows = nodeRows(all, inventory->vpnNodes);
            inventory->collection.assign(rows);
            std::string array{ "[" };
            for (const auto& row : rows) {
                if (array.size() > 1) {
                    array += ',';
                }
                array += row.json;
            }
            co_return service::middleware::dataJson(array + "]");
        };
        std::vector<service::middleware::LiveChannel> channels;
        channels.push_back({ "nodes", { std::string(topic::kEdge), std::string(topic::kEdgeGroup), std::string(topic::kVpn) }, nodes, [nodes, inventory](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
                                co_await service::middleware::authPort(request).requirePermission(request, request.userId, "iot:edge:query");
                                const auto ids = co_await EdgeService::instance().changedNodeIds(request, changes, inventory->vpnNodes);
                                if (!ids) {
                                    co_return co_await nodes(request);
                                }
                                if (ids->empty()) {
                                    co_return std::nullopt;
                                }
                                const auto changed = co_await EdgeService::instance().inventory(request, *ids);
                                auto vpnNodes = inventory->vpnNodes;
                                for (const auto& id : *ids) {
                                    vpnNodes.erase(id);
                                }
                                const auto rows = nodeRows(changed, vpnNodes);
                                auto answer = inventory->collection.answer(*ids, rows);
                                switch (answer.outcome) {
                                    case service::middleware::LiveCollection::Outcome::Unchanged:
                                        inventory->vpnNodes = std::move(vpnNodes);
                                        co_return std::nullopt;
                                    case service::middleware::LiveCollection::Outcome::Delta:
                                        inventory->vpnNodes = std::move(vpnNodes);
                                        co_return std::move(answer.payload);
                                    case service::middleware::LiveCollection::Outcome::Snapshot:
                                        break;
                                }
                                co_return co_await nodes(request);
                            }, false, false, "nodes" });
        if (nodeId) {
            const auto id = *nodeId;
            auto detail = [id](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
                co_await service::middleware::authPort(request).requirePermission(request, request.userId, "iot:edge:query");
                co_return service::middleware::dataJson(service::middleware::modelJson(co_await EdgeService::instance().detail(request, id)));
            };
            channels.push_back({ "detail", { std::string(topic::kEdge) }, detail, [detail, id](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
                                    if (!touches(changes, topic::kEdge, id)) {
                                        co_return std::nullopt;
                                    }
                                    co_return co_await detail(request);
                                }, false, false, "detail:" + id });
            if (ioEnabled) {
                struct IoView final {
                    std::string payload;
                    service::message::live::ChangeSet::Ids devices;
                };

                const auto view = std::make_shared<IoView>();
                auto io = [id, view](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
                    co_await service::middleware::authPort(request).requirePermission(request, request.userId, "iot:edge:query");
                    const auto state = co_await EdgeService::instance().ioState(request, id);
                    view->devices.clear();
                    for (const auto& channel : state.get<"channels">()) {
                        for (const auto& binding : channel.get<"bindings">()) {
                            view->devices.emplace(binding.get<"deviceId">().view());
                        }
                    }
                    view->payload = service::middleware::dataJson(service::middleware::modelJson(state));
                    co_return view->payload;
                };
                channels.push_back({ "io", { std::string(topic::kEdgeIo), std::string(topic::kEdge), std::string(topic::kDevice) }, io, [io, id, view](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
                                        const auto* devices = changes.find(topic::kDevice);
                                        const bool boundDeviceChanged = devices && (!*devices || touchesAny(**devices, view->devices));
                                        if (!touches(changes, topic::kEdgeIo, id) && !touches(changes, topic::kEdge, id) && !boundDeviceChanged) {
                                            co_return std::nullopt;
                                        }
                                        const auto previous = view->payload;
                                        auto next = co_await io(request);
                                        if (next == previous) {
                                            co_return std::nullopt;
                                        }
                                        co_return next;
                                    }, false, false, "io:" + id });
            }
            if (dtuEnabled) {
                auto dtu = [id](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
                    co_await service::middleware::authPort(request).requirePermission(request, request.userId, "iot:edge:query");
                    co_return service::middleware::dataJson(co_await EdgeService::instance().dtuChannels(request, id));
                };
                channels.push_back({ "dtu", { std::string(topic::kEdgeDtu) }, dtu, [dtu, id](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
                                        if (!touches(changes, topic::kEdgeDtu, id)) {
                                            co_return std::nullopt;
                                        }
                                        co_return co_await dtu(request);
                                    }, false, false, "dtu:" + id });
            }
            if (logsEnabled) {
                const auto logLimit = logsScope.limit;
                const auto logLevel = logsScope.level.value_or(std::string{});
                const auto logSource = logsScope.source.value_or(std::string{});
                auto logs = [id, logsScope](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
                    co_await service::middleware::authPort(request).requirePermission(request, request.userId, "iot:edge:query");
                    LogsQuery query{};
                    query.set<"limit">(logsScope.limit);
                    if (logsScope.level) {
                        query.set<"level">(*logsScope.level);
                    }
                    if (logsScope.source) {
                        query.set<"source">(*logsScope.source);
                    }
                    co_return service::middleware::dataJson(service::middleware::modelJson(co_await EdgeService::instance().logSnapshot(request, id, query)));
                };
                channels.push_back({ "logs", { std::string(topic::kEdgeLogs) }, logs, [logs, id](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
                                        if (!touches(changes, topic::kEdgeLogs, id)) {
                                            co_return std::nullopt;
                                        }
                                        co_return co_await logs(request);
                                    }, false, false, "logs:" + id + ":" + logLevel + ":" + logSource + ":" + std::to_string(logLimit) });
            }
            if (vpnEnabled) {
                // VPN changes carry network ids: the view changes when the node
                // held or now holds a peer in one of them.
                const auto networks = std::make_shared<service::message::live::ChangeSet::Ids>();
                auto vpn = [id, networks](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
                    co_await service::middleware::authPort(request).requirePermission(request, request.userId, "iot:edge:query");
                    *networks = co_await EdgeService::instance().nodeNetworks(request, id);
                    co_return service::middleware::dataJson(co_await EdgeService::instance().vpnState(request, id));
                };
                channels.push_back({ "vpn", { std::string(topic::kVpn), std::string(topic::kEdge) }, vpn, [vpn, id, networks](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
                                        bool changed = touches(changes, topic::kEdge, id);
                                        if (const auto* ids = changes.find(topic::kVpn); !changed && ids) {
                                            changed = !*ids || touchesAny(**ids, *networks) ||
                                                touchesAny(**ids, co_await EdgeService::instance().nodeNetworks(request, id));
                                        }
                                        if (!changed) {
                                            co_return std::nullopt;
                                        }
                                        co_return co_await vpn(request);
                                    }, false, false, "vpn:" + id });
            }
        }
        return channels;
    }

    ruvia::task<ruvia::http_response> updateEventsScope(ruvia::context& c, const EdgeSessionParams& params, const EdgeEventsScopeBody& body) {
        const auto userId = service::middleware::requireAuth(c).userId;
        const bool ioEnabled = body.get<"io">().value_or(false);
        const bool logsEnabled = body.get<"logs">().value_or(false);
        const bool vpnEnabled = body.get<"vpn">().value_or(false);
        const auto& nodeId = body.get<"nodeId">();
        if ((ioEnabled || logsEnabled || vpnEnabled) && (!nodeId || nodeId->view().empty())) {
            service::common::fail(17003, "实时范围缺少节点 ID", 400);
        }
        const auto& channelScope = c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
        const auto scopeJson = ruvia::to_json(body);
        const bool published = co_await service::middleware::publishLiveScope(
            ruvia::redis(c),
            channelScope,
            params.get<"sessionId">().view(),
            userId,
            "edge",
            std::string_view(scopeJson.data(), scopeJson.size())
        );
        if (!published) {
            service::common::fail(service::common::kNotFoundErrorCode, "实时订阅会话不存在或已关闭", 404);
        }
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<void> pageEvents(ruvia::context& c, const EdgeEventsQuery& scope, const LogsQuery& logsQuery) {
        namespace topic = service::message::live::topic;
        const auto nodeId = scope.get<"nodeId">() ? std::optional<std::string>(std::string(scope.get<"nodeId">()->view())) : std::nullopt;
        if ((scope.get<"logs">() || scope.get<"vpn">() || scope.get<"io">()) && !nodeId) {
            service::common::fail(17003, "实时范围缺少节点 ID", 400);
        }

        const auto inventory = std::make_shared<EdgeInventoryState>();
        EdgeLogsScope initialLogsScope{
            .limit = logsQuery.get<"limit">(),
            .level = logsQuery.get<"level">() ? std::optional<std::string>(std::string(logsQuery.get<"level">()->view())) : std::nullopt,
            .source = logsQuery.get<"source">() ? std::optional<std::string>(std::string(logsQuery.get<"source">()->view())) : std::nullopt,
        };
        auto channels = buildEdgeChannels(
            inventory,
            nodeId,
            scope.get<"io">(),
            scope.get<"dtu">(),
            scope.get<"logs">(),
            scope.get<"vpn">(),
            std::move(initialLogsScope)
        );
        const auto sessionId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        std::vector<std::string> extraTopics{
            std::string(topic::kEdge),
            std::string(topic::kEdgeGroup),
            std::string(topic::kEdgeIo),
            std::string(topic::kEdgeDtu),
            std::string(topic::kEdgeLogs),
            std::string(topic::kVpn),
            std::string(topic::kDevice)
        };
        co_await service::middleware::serveLiveDynamic(
            service::middleware::EventStreamRequest{ c },
            service::middleware::requireAuth(c).userId,
            sessionId,
            "edge",
            std::move(extraTopics),
            std::move(channels),
            [inventory](ruvia::context&, std::string_view scopeJson) -> ruvia::task<std::vector<service::middleware::LiveChannel>> {
                const auto parsed = ruvia::parse_json<EdgeEventsScopeBody>(scopeJson);
                if (!parsed.has_value()) {
                    co_return buildEdgeChannels(inventory, std::nullopt, false, false, false, false, {});
                }
                const auto& body = parsed.value();
                const auto nextNodeId = (body.get<"nodeId">() && !body.get<"nodeId">()->view().empty())
                    ? std::optional<std::string>(std::string(body.get<"nodeId">()->view()))
                    : std::nullopt;
                EdgeLogsScope nextLogs{};
                if (const auto limit = body.get<"limit">()) {
                    nextLogs.limit = *limit;
                }
                if (const auto& level = body.get<"level">(); level && !level->view().empty()) {
                    nextLogs.level = std::string(level->view());
                }
                if (const auto& source = body.get<"source">(); source && !source->view().empty()) {
                    nextLogs.source = std::string(source->view());
                }
                co_return buildEdgeChannels(
                    inventory,
                    nextNodeId,
                    body.get<"io">().value_or(false),
                    body.get<"dtu">().value_or(false),
                    body.get<"logs">().value_or(false),
                    body.get<"vpn">().value_or(false),
                    std::move(nextLogs)
                );
            },
            [&c] {
                (void)service::middleware::requireAuth(c);
            }
        );
    }

    ruvia::task<ruvia::http_response> list(ruvia::context& c, const EdgeListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await EdgeService::instance().list(request, query.get<"page">(), query.get<"pageSize">(), text(query.get<"keyword">()), text(query.get<"status">()), text(query.get<"groupId">()));
        co_return c.json(service::common::ok<EdgePageResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> detail(ruvia::context& c, const EdgeIdParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto result = co_await EdgeService::instance().detail(request, body.get<"id">().view());
        co_return c.json(service::common::ok<EdgeNodeResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> groups(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<EdgeGroupsResponse>(co_await EdgeService::instance().groups(request)));
    }

    ruvia::task<ruvia::http_response> createGroup(ruvia::context& c, const EdgeGroupBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().createGroup(request, body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> updateGroup(ruvia::context& c, const EdgeIdParams& params, const EdgeGroupBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().updateGroup(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> removeGroup(ruvia::context& c, const EdgeIdParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().removeGroup(request, body.get<"id">().view());
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> enrollment(ruvia::context& c, const EdgeIdParams& params, const EnrollmentBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().setEnrollment(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> removeEnrollment(ruvia::context& c, const EdgeIdParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().removeEnrollment(request, body.get<"id">().view());
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> reorderNodes(ruvia::context& c, const ReorderNodesBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().reorderNodes(request, body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> renameNode(ruvia::context& c, const EdgeIdParams& params, const NodeNameBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().renameNode(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> setNodeGroup(ruvia::context& c, const EdgeIdParams& params, const NodeGroupBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().setNodeGroup(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> network(ruvia::context& c, const EdgeIdParams& params, const NetworkBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().queueNetwork(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> dtuChannels(ruvia::context& c, const EdgeIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await EdgeService::instance().dtuChannels(request, params.get<"id">().view())));
    }

    ruvia::task<ruvia::http_response> saveDtuChannel(ruvia::context& c, const EdgeIdParams& params, const DtuChannelBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto raw = co_await c.request().body_text();
        co_await EdgeService::instance().saveDtuChannel(request, params.get<"id">().view(), body, raw);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> deleteDtuChannel(ruvia::context& c, const DtuChannelParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().deleteDtuChannel(request, body.get<"id">().view(), body.get<"channelId">().view());
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> sync(ruvia::context& c, const EdgeIdParams& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        (void)co_await EdgeService::queueSnapshot(request, body.get<"id">().view(), request.userId);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> reuseFirmware(ruvia::context& c, const EdgeIdParams& params, const FirmwareReuseBody& body) {

        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto id = params.get<"id">().view();
        FirmwareReuseResult result{};
        result.set<"reused">(co_await EdgeService::instance().reuseFirmware(request, id, body));
        co_return c.json(result);
    }

    ruvia::task<ruvia::http_response> uploadFirmware(ruvia::context& c, const EdgeIdParams& params, const FirmwareUploadBody& configuration) {

        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (c.request().header("Content-Type").value_or("") != "application/octet-stream") {
            service::common::fail(17015, "固件上传需要 application/octet-stream", 415);
        }
        const auto id = params.get<"id">().view();
        try {
            const auto directory = co_await EdgeService::instance().prepareFirmwareUpload(request, id);
            service::edge_node::FirmwareUpload file(service::utils::nextUuid(request.template worker_state<service::common::UuidV7State>()), directory, static_cast<std::uint64_t>(configuration.get<"sizeBytes">()));
            auto& reader = c.request_body();
            while (auto chunk = co_await reader.read()) {
                auto remaining = *chunk;
                while (!remaining.empty()) {
                    const auto bytes = remaining.first(std::min(remaining.size(), service::edge_node::FirmwareUpload::kChunkBytes));
                    try {
                        file.appendBytes(std::string_view(reinterpret_cast<const char*>(bytes.data()), bytes.size()));
                    } catch (const std::invalid_argument&) {
                        service::common::fail(17017, "固件内容超出声明大小", 400);
                    }
                    remaining = remaining.subspan(bytes.size());
                }
            }
            std::string hash;
            try {
                hash = file.finish();
            } catch (const std::invalid_argument&) {
                service::common::fail(17017, "固件上传尚未完成", 400);
            }
            (void)service::middleware::requireAuth(c);
            co_await service::middleware::authPort(request).requirePermission(request, request.userId, "iot:edge:firmware");
            co_await EdgeService::instance().finishFirmwareUpload(request, id, configuration, file.path, hash, static_cast<std::int64_t>(file.received));
        } catch (const ruvia::http_error&) {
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
        LogsQuery query;
        query.set<"limit">(kDefaultLogsLimit);
        (void)co_await EdgeService::instance().logs(request, body.get<"id">().view(), query);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<ruvia::http_response> logLevel(ruvia::context& c, const EdgeIdParams& params, const LogLevelBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await EdgeService::instance().setLogLevel(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }
};

} // namespace service::edge_node
