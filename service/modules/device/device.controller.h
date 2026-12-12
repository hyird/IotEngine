#pragma once

#include <algorithm>
#include <cctype>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/http.h"
#include "service/common/message_live.h"
#include "service/middleware/auth.h"
#include "service/middleware/live.h"
#include "service/middleware/permission.h"
#include "service/modules/device/device.service.h"
#include "service/modules/device/device.types.h"
#include "service/utils/uuid.h"

namespace service::device {

class DeviceController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/devices", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(DeviceController)
    // 共享流按频道独立鉴权，不能把设备、分组及用户频道改成整体 AND 权限。
    RUVIA_GET("/events", deviceEvents, ruvia::query_model<DeviceEventsQuery>);
    RUVIA_PUT("/events/:sessionId", updateEventsScope, ruvia::path_model<DeviceSessionParams>, ruvia::json_body<DeviceEventsScopeBody>);
    RUVIA_PUT("/:id/debug", setDebug, service::middleware::PermissionMiddleware<"iot:device:edit">, ruvia::path_model<DeviceIdParams>, ruvia::json_body<DeviceDebugBody>);
    // 设备
    RUVIA_GET("/options", options, service::middleware::PermissionMiddleware<"iot:device:query">);
    // 设备分组（统一收编到 /v1/devices/groups）
    RUVIA_GET("/groups/:id/shares", groupShares, service::middleware::PermissionMiddleware<"iot:device-group:share">, ruvia::path_model<DeviceIdParams>);
    RUVIA_GET("/groups/:id/share-targets", groupShareTargets, service::middleware::PermissionMiddleware<"iot:device-group:share">, ruvia::path_model<DeviceIdParams>);
    RUVIA_PUT("/groups/:id/shares", replaceGroupShares, service::middleware::PermissionMiddleware<"iot:device-group:share">, ruvia::path_model<DeviceIdParams>, ruvia::json_body<ReplaceDeviceSharesBody>);
    RUVIA_POST("/groups", groupCreate, service::middleware::PermissionMiddleware<"iot:device-group:add">, ruvia::json_body<CreateDeviceGroupBody>);
    RUVIA_PUT("/groups/:id", groupUpdate, service::middleware::PermissionMiddleware<"iot:device-group:edit">, ruvia::path_model<DeviceIdParams>, ruvia::json_body<UpdateDeviceGroupBody>);
    RUVIA_DELETE("/groups/:id", groupRemove, service::middleware::PermissionMiddleware<"iot:device-group:delete">, ruvia::path_model<DeviceIdParams>);
    RUVIA_GET("/:id/history", history, service::middleware::PermissionMiddleware<"iot:device:query">, ruvia::path_model<DeviceIdParams>, ruvia::query_model<DeviceHistoryQuery>);
    RUVIA_GET("/:id/shares", shares, service::middleware::PermissionMiddleware<"iot:device:share">, ruvia::path_model<DeviceIdParams>);
    RUVIA_GET("/:id/share-targets", shareTargets, service::middleware::PermissionMiddleware<"iot:device:share">, ruvia::path_model<DeviceIdParams>);
    RUVIA_PUT("/:id/shares", replaceShares, service::middleware::PermissionMiddleware<"iot:device:share">, ruvia::path_model<DeviceIdParams>, ruvia::json_body<ReplaceDeviceSharesBody>);
    // 设备（带参数的通配路由放在静态路由之后）
    RUVIA_PUT("/order", reorder, service::middleware::PermissionMiddleware<"iot:device:edit">, ruvia::json_body<ReorderDevicesBody>);
    RUVIA_GET("/:id", detail, service::middleware::PermissionMiddleware<"iot:device:query">, ruvia::path_model<DeviceIdParams>);
    RUVIA_GET("/", list, service::middleware::PermissionMiddleware<"iot:device:query">);
    RUVIA_POST("/", create, service::middleware::PermissionMiddleware<"iot:device:add">, ruvia::json_body<CreateDeviceBody>);
    RUVIA_PUT("/:id", update, service::middleware::PermissionMiddleware<"iot:device:edit">, ruvia::path_model<DeviceIdParams>, ruvia::json_body<UpdateDeviceBody>);
    RUVIA_DELETE("/:id", remove, service::middleware::PermissionMiddleware<"iot:device:delete">, ruvia::path_model<DeviceIdParams>);
    RUVIA_ROUTES_END

  private:
    friend class ModbusDeviceController;

    ruvia::task<ruvia::http_response> setDebug(ruvia::context& c, const DeviceIdParams& params, const DeviceDebugBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DeviceService::instance().setDebug(request, params.get<"id">().view(), body.get<"enabled">());
        co_return c.json(service::common::operation("调试设置已保存"));
    }

    ruvia::task<ruvia::http_response> reorder(ruvia::context& c, const ReorderDevicesBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DeviceService::instance().reorder(request, body);
        co_return c.json(service::common::operation("设备排序已保存"));
    }

    // ---- 设备 ----
    ruvia::task<ruvia::http_response> list(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<DevicePageResponse>(co_await DeviceService::instance().list(request)));
    }

    struct DeviceLiveState final {
        std::string debugDeviceId;
        bool debugAuthorized{};
    };

    static std::vector<service::middleware::LiveChannel> buildDeviceChannels(
        const std::shared_ptr<std::vector<service::middleware::LiveChannel>>& baseChannels,
        const std::shared_ptr<DeviceLiveState>& liveState,
        std::optional<std::string_view> debugDeviceId,
        std::optional<std::string_view> commandIds
    ) {
        namespace topic = service::message::live::topic;
        std::vector<service::middleware::LiveChannel> channels = *baseChannels;
        if (debugDeviceId && !debugDeviceId->empty()) {
            std::string debugId(*debugDeviceId);
            liveState->debugDeviceId = debugId;
            liveState->debugAuthorized = false;
            auto snapshot = [deviceId = debugId, liveState](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
                liveState->debugAuthorized = false;
                co_await service::middleware::requirePermission(request, "iot:device:edit");
                auto payload = service::middleware::modelJson(service::common::ok<DeviceDebugPacketsResponse>(co_await DeviceService::instance().debugPackets(request, deviceId)));
                liveState->debugAuthorized = true;
                co_return payload;
            };
            auto update = [snapshot, deviceId = debugId](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
                if (!touches(changes, topic::kPacketDebug, { deviceId })) {
                    co_return std::nullopt;
                }
                co_return co_await snapshot(request);
            };
            channels.push_back({ "packets", { std::string(topic::kPacketDebug) }, snapshot, update, false, false, "packets:" + debugId });
        } else {
            liveState->debugDeviceId.clear();
            liveState->debugAuthorized = false;
        }
        if (commandIds && !commandIds->empty()) {
            auto channel = commandChannel(*commandIds);
            channel.scopeKey = "commands:" + std::string(*commandIds);
            channels.push_back(std::move(channel));
        }
        return channels;
    }

    static ruvia::task<void> requireAnyDeviceEventsPermission(service::middleware::RequestContext& request) {
        try {
            co_await service::middleware::requirePermission(request, "iot:device:query");
            co_return;
        } catch (const service::common::HttpError& error) {
            if (error.status().value() != 403) {
                throw;
            }
        }
        co_await service::middleware::requirePermission(request, "iot:device-group:query");
    }

    ruvia::task<ruvia::http_response> updateEventsScope(ruvia::context& c, const DeviceSessionParams& params, const DeviceEventsScopeBody& body) {
        const auto userId = service::middleware::requireAuth(c).userId;
        service::middleware::RequestContext request(c, userId);
        co_await requireAnyDeviceEventsPermission(request);
        if (const auto& debugId = body.get<"debugDeviceId">(); debugId && !debugId->view().empty()) {
            co_await service::middleware::requirePermission(request, "iot:device:edit");
        }
        if (const auto& commandIds = body.get<"commandIds">(); commandIds && !commandIds->view().empty()) {
            co_await service::middleware::requirePermission(request, "iot:device:command");
        }
        const auto& channelScope = c.template worker_state<std::optional<service::common::WorkerIdentity>>().value().channels;
        const auto scopeJson = ruvia::to_json(body);
        const bool published = co_await service::middleware::publishLiveScope(
            ruvia::redis(c),
            channelScope,
            params.get<"sessionId">().view(),
            userId,
            "device",
            std::string_view(scopeJson.data(), scopeJson.size())
        );
        if (!published) {
            service::common::fail(service::common::kNotFoundErrorCode, "实时订阅会话不存在或已关闭", 404);
        }
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<void> deviceEvents(ruvia::context& c, const DeviceEventsQuery& events) {
        namespace topic = service::message::live::topic;
        (void)service::middleware::requireAuth(c);
        auto baseChannels = std::make_shared<std::vector<service::middleware::LiveChannel>>();
        baseChannels->push_back(deviceRows<DevicePageResponse>("devices", { std::string(topic::kDevice), std::string(topic::kDeviceState), std::string(topic::kDeviceGroup), std::string(topic::kLink), std::string(topic::kProtocol), std::string(topic::kEdge) }, [](service::middleware::RequestContext& request, const std::vector<std::string>* ids) {
            return DeviceService::instance().list(request, ids);
        }));
        baseChannels->back().scopeKey = "devices";
        // 分组树的设备计数随设备增删、换组变化；设备主题只来自配置写入，不含遥测。
        baseChannels->push_back({ "groups", { std::string(topic::kDeviceGroup), std::string(topic::kDevice) }, [](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
                                     co_await service::middleware::requirePermission(request, "iot:device-group:query");
                                     co_return service::middleware::modelJson(service::common::ok<DeviceGroupListResponse>(co_await DeviceService::instance().listGroups(request)));
                                 },
                                  {},
                                  false,
                                  false,
                                  "groups" });
        // device-group：分组改挂父级会改变继承的共享范围，受影响设备按子树重新判定可见性。
        baseChannels->push_back(deviceRows<DeviceRealtimeResponse>("realtime", { std::string(topic::kDeviceRealtime), std::string(topic::kDeviceState), std::string(topic::kDevice), std::string(topic::kDeviceGroup), std::string(topic::kLink), std::string(topic::kProtocol), std::string(topic::kEdge) }, [](service::middleware::RequestContext& request, const std::vector<std::string>* ids) {
            return DeviceService::instance().realtime(request, ids);
        }));
        baseChannels->back().scopeKey = "realtime";

        auto liveState = std::make_shared<DeviceLiveState>();
        const auto initialDebug = events.get<"debugDeviceId">() ? std::optional<std::string_view>(events.get<"debugDeviceId">()->view()) : std::nullopt;
        const auto initialCommands = events.get<"commandIds">() ? std::optional<std::string_view>(events.get<"commandIds">()->view()) : std::nullopt;
        auto channels = buildDeviceChannels(baseChannels, liveState, initialDebug, initialCommands);
        const auto sessionId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        std::vector<std::string> extraTopics{
            std::string(topic::kPacketDebug),
            std::string(topic::kCommand)
        };
        co_await service::middleware::serveLiveDynamic(
            service::middleware::EventStreamRequest{ c },
            service::middleware::requireAuth(c).userId,
            sessionId,
            "device",
            std::move(extraTopics),
            std::move(channels),
            [baseChannels, liveState](ruvia::context&, std::string_view scopeJson) -> ruvia::task<std::vector<service::middleware::LiveChannel>> {
                const auto parsed = ruvia::parse_json<DeviceEventsScopeBody>(scopeJson);
                if (!parsed.has_value()) {
                    co_return buildDeviceChannels(baseChannels, liveState, std::nullopt, std::nullopt);
                }
                const auto& body = parsed.value();
                const auto debugId = (body.get<"debugDeviceId">() && !body.get<"debugDeviceId">()->view().empty())
                    ? std::optional<std::string_view>(body.get<"debugDeviceId">()->view())
                    : std::nullopt;
                const auto commandIds = (body.get<"commandIds">() && !body.get<"commandIds">()->view().empty())
                    ? std::optional<std::string_view>(body.get<"commandIds">()->view())
                    : std::nullopt;
                co_return buildDeviceChannels(baseChannels, liveState, debugId, commandIds);
            },
            [&c] {
                (void)service::middleware::requireAuth(c);
            },
            [&c, liveState]() -> ruvia::task<void> {
                if (!liveState->debugDeviceId.empty() && liveState->debugAuthorized) {
                    co_await DeviceService::touchDebug(ruvia::redis(c), liveState->debugDeviceId);
                }
                co_return;
            }
        );
    }

    static service::middleware::LiveChannel commandChannel(std::string_view ids, bool requireQuery = false, bool closeOnTerminal = false) {
        namespace topic = service::message::live::topic;
        std::set<std::string, std::less<>> subscribed;
        for (const auto id : service::message::live::splitIds(ids)) {
            subscribed.emplace(id);
        }
        auto snapshot = [ids = std::string(ids), requireQuery](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
            if (requireQuery) {
                co_await service::middleware::requirePermission(request, "iot:device:query");
            }
            co_return service::middleware::modelJson(service::common::ok<DeviceCommandStatusesResponse>(co_await deviceCommandPort(request).statuses(request, ids)));
        };
        auto update = [snapshot, subscribed = std::move(subscribed)](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
            if (!touches(changes, topic::kCommand, subscribed)) {
                co_return std::nullopt;
            }
            co_return co_await snapshot(request);
        };
        return { "commands", { std::string(topic::kCommand) }, snapshot, update, closeOnTerminal, closeOnTerminal };
    }

    // Whether `topic` changed as a whole or for one of `ids`.
    static bool touches(const service::message::live::ChangeSet& changes, std::string_view topic, const std::set<std::string, std::less<>>& ids) {
        const auto* changed = changes.find(topic);
        if (changed == nullptr) {
            return false;
        }
        if (!*changed) {
            return true;
        }
        return std::ranges::any_of(**changed, [&ids](const std::string& id) {
            return ids.contains(id);
        });
    }

    // Devices whose rows the changes may alter; nullopt when a topic changed as
    // a whole. Link, protocol, edge and group ids map to the devices showing them.
    static ruvia::task<std::optional<service::message::live::ChangeSet::Ids>> changedDevices(service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) {
        namespace topic = service::message::live::topic;
        service::message::live::ChangeSet::Ids devices;
        std::vector<std::string> links;
        std::vector<std::string> protocols;
        std::vector<std::string> nodes;
        std::vector<std::string> groups;
        for (const auto& [name, ids] : changes.topics) {
            if (!ids) {
                co_return std::nullopt;
            }
            auto* related = name == topic::kLink ? &links
                : name == topic::kProtocol       ? &protocols
                : name == topic::kEdge           ? &nodes
                : name == topic::kDeviceGroup    ? &groups
                                                 : nullptr;
            if (related != nullptr) {
                related->insert(related->end(), ids->begin(), ids->end());
            } else {
                devices.insert(ids->begin(), ids->end());
            }
        }
        for (auto& id : co_await DeviceService::instance().devicesReferencing(request, links, protocols, nodes, groups)) {
            devices.insert(std::move(id));
        }
        co_return devices;
    }

    // Entity collection channel over the scoped device rows (non-paginated):
    // changes re-read only the affected devices and answer with a delta.
    template <typename Response, typename Read>
    static service::middleware::LiveChannel deviceRows(std::string event, std::vector<std::string> topics, Read read, std::vector<std::string> scope = {}) {
        auto sharedScope = std::make_shared<const std::vector<std::string>>(std::move(scope));
        auto visible = std::make_shared<service::middleware::LiveCollection>();
        auto snapshot = [visible, read, sharedScope](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
            co_await service::middleware::requirePermission(request, "iot:device:query");
            auto page = co_await read(request, sharedScope->empty() ? nullptr : sharedScope.get());
            visible->assign(rows(page));
            co_return service::middleware::modelJson(service::common::ok<Response>(std::move(page)));
        };
        auto update = [visible, read, snapshot, sharedScope](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
            co_await service::middleware::requirePermission(request, "iot:device:query");
            auto requested = co_await changedDevices(request, changes);
            if (!requested) {
                co_return co_await snapshot(request);
            }
            if (!sharedScope->empty()) {
                std::erase_if(*requested, [&sharedScope](const std::string& id) {
                    return !std::ranges::binary_search(*sharedScope, id);
                });
            }
            if (requested->empty()) {
                co_return std::nullopt;
            }
            const std::vector<std::string> ids(requested->begin(), requested->end());
            const auto page = co_await read(request, &ids);
            auto answer = visible->answer(*requested, rows(page));
            if (answer.outcome == service::middleware::LiveCollection::Outcome::Snapshot) {
                co_return co_await snapshot(request);
            }
            if (answer.outcome == service::middleware::LiveCollection::Outcome::Unchanged) {
                co_return std::nullopt;
            }
            co_return std::move(answer.payload);
        };
        return { std::move(event), std::move(topics), snapshot, update };
    }

    template <typename Page>
    static std::vector<service::middleware::LiveCollection::Row> rows(const Page& page) {
        std::vector<service::middleware::LiveCollection::Row> result;
        if (const auto& list = page.template get<"list">()) {
            for (const auto& item : *list) {
                const auto& id = item.template get<"id">();
                result.push_back({ id ? std::string(id->view()) : std::string(), service::middleware::modelJson(item) });
            }
        }
        return result;
    }

    ruvia::task<ruvia::http_response> options(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<DeviceOptionsResponse>(co_await DeviceService::instance().options(request)));
    }

    ruvia::task<ruvia::http_response> detail(ruvia::context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<DeviceDetailResponse>(co_await DeviceService::instance().detail(request, params.get<"id">().view())));
    }

    ruvia::task<ruvia::http_response> history(ruvia::context& c, const DeviceIdParams& params, const DeviceHistoryQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await DeviceService::instance().history(request, params.get<"id">().view(), query)));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c, const CreateDeviceBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DeviceService::instance().create(request, body);
        co_return c.json(service::common::operation("创建成功"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c, const DeviceIdParams& params, const UpdateDeviceBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DeviceService::instance().update(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("更新成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DeviceService::instance().remove(request, params.get<"id">().view());
        co_return c.json(service::common::operation("删除成功"));
    }

    ruvia::task<ruvia::http_response> shares(ruvia::context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<DeviceSharesResponse>(co_await DeviceShareService::instance().list(request, params.get<"id">().view())));
    }

    ruvia::task<ruvia::http_response> shareTargets(ruvia::context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<DeviceShareTargetsResponse>(co_await DeviceShareService::instance().targets(request, params.get<"id">().view())));
    }

    ruvia::task<ruvia::http_response> replaceShares(ruvia::context& c, const DeviceIdParams& params, const ReplaceDeviceSharesBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DeviceShareService::instance().replace(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("设备分享已更新"));
    }

    // ---- 设备分组 ----

    ruvia::task<ruvia::http_response> groupShares(ruvia::context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<DeviceSharesResponse>(co_await DeviceShareService::instance().listGroup(request, params.get<"id">().view())));
    }

    ruvia::task<ruvia::http_response> groupShareTargets(ruvia::context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<DeviceShareTargetsResponse>(co_await DeviceShareService::instance().groupTargets(request, params.get<"id">().view())));
    }

    ruvia::task<ruvia::http_response> replaceGroupShares(ruvia::context& c, const DeviceIdParams& params, const ReplaceDeviceSharesBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DeviceShareService::instance().replaceGroup(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("设备分组分享已更新"));
    }

    ruvia::task<ruvia::http_response> groupCreate(ruvia::context& c, const CreateDeviceGroupBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DeviceService::instance().createGroup(request, body);
        co_return c.json(service::common::operation("创建成功"));
    }

    ruvia::task<ruvia::http_response> groupUpdate(ruvia::context& c, const DeviceIdParams& params, const UpdateDeviceGroupBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DeviceService::instance().updateGroup(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("更新成功"));
    }

    ruvia::task<ruvia::http_response> groupRemove(ruvia::context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await DeviceService::instance().removeGroup(request, params.get<"id">().view());
        co_return c.json(service::common::operation("删除成功"));
    }
};

class ModbusDeviceController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/modbus-server", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(ModbusDeviceController)
    RUVIA_GET("/devices", devices, service::middleware::PermissionMiddleware<"iot:device:query">);
    RUVIA_GET("/devices/:id/points", points, service::middleware::PermissionMiddleware<"iot:device:query">, ruvia::path_model<DeviceIdParams>);
    RUVIA_GET("/events", events, service::middleware::PermissionMiddleware<"iot:device:query">, ruvia::query_model<ModbusDevicesQuery>);
    RUVIA_GET("/commands/events", commandEvents, service::middleware::PermissionMiddleware<"iot:device:query">, service::middleware::PermissionMiddleware<"iot:device:command">, ruvia::query_model<ModbusCommandEventsQuery>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> devices(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<DeviceOptionsResponse>(co_await DeviceService::instance().options(request)));
    }

    ruvia::task<ruvia::http_response> points(ruvia::context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<ModbusPointsResponse>(co_await DeviceService::instance().modbusPoints(request, params.get<"id">().view())));
    }

    static std::vector<std::string> validatedIds(std::string_view input, std::size_t maximum) {
        std::set<std::string, std::less<>> ids;
        for (const auto id : service::message::live::splitIds(input)) {
            if (!ruvia::uuid::try_parse(id)) {
                service::common::fail(10002, "订阅 ID 列表无效", 400);
            }
            std::string canonical(id);
            std::ranges::transform(canonical, canonical.begin(), [](unsigned char ch) {
                return static_cast<char>(std::tolower(ch));
            });
            if (!ids.insert(std::move(canonical)).second || ids.size() > maximum) {
                service::common::fail(10002, "订阅 ID 列表无效", 400);
            }
        }
        if (ids.empty() || input.size() != ids.size() * 37 - 1) {
            service::common::fail(10002, "订阅 ID 列表无效", 400);
        }
        return { ids.begin(), ids.end() };
    }

    ruvia::task<void> events(ruvia::context& c, const ModbusDevicesQuery& query) {
        namespace topic = service::message::live::topic;
        auto ids = validatedIds(query.get<"deviceIds">().view(), 128);
        std::vector<service::middleware::LiveChannel> channels;
        const auto read = [](service::middleware::RequestContext& request, const std::vector<std::string>* scope) {
            return DeviceService::instance().realtime(request, scope, DeviceService::RealtimeView::ModbusGateway);
        };
        channels.push_back(DeviceController::deviceRows<DeviceRealtimeResponse>("realtime", { std::string(topic::kDeviceRealtime), std::string(topic::kDeviceState), std::string(topic::kDevice), std::string(topic::kDeviceGroup), std::string(topic::kLink), std::string(topic::kProtocol), std::string(topic::kEdge) }, read, std::move(ids)));
        co_await serve(c, std::move(channels));
    }

    ruvia::task<void> commandEvents(ruvia::context& c, const ModbusCommandEventsQuery& query) {
        const service::middleware::EventStreamRequest live{ c };
        const auto ids = validatedIds(query.get<"commandIds">().view(), 256);
        std::string scope;
        for (const auto& id : ids) {
            if (!scope.empty()) {
                scope += ',';
            }
            scope += id;
        }
        service::middleware::RequestContext preflight(c, service::middleware::requireAuth(c).userId);
        (void)co_await deviceCommandPort(preflight).statuses(preflight, scope);
        std::vector<service::middleware::LiveChannel> channels;
        channels.push_back(DeviceController::commandChannel(scope, true, true));
        co_await service::middleware::serveLive(live, service::middleware::requireAuth(c).userId, std::move(channels), [&c] {
            (void)service::middleware::requireAuth(c);
        });
    }

    static ruvia::task<void> serve(ruvia::context& c, std::vector<service::middleware::LiveChannel> channels) {
        co_await service::middleware::serveLive(service::middleware::EventStreamRequest{ c }, service::middleware::requireAuth(c).userId, std::move(channels), [&c] {
            (void)service::middleware::requireAuth(c);
        });
    }
};

} // namespace service::device
