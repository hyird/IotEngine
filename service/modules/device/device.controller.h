#pragma once

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/debug/debug.service.h"
#include "service/modules/device/device.service.h"
#include "service/modules/device/device.types.h"
#include "service/modules/device/group/group.service.h"
#include "service/modules/device/history/history.service.h"
#include "service/modules/device/live/live.query.h"
#include "service/modules/device/query/detail.query.h"
#include "service/modules/device/query/query.service.h"
#include "service/modules/device/share/share.service.h"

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
    ruvia::task<ruvia::http_response> setDebug(ruvia::buffered_context& c, const DeviceIdParams& params, const DeviceDebugBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceDebugService::setEnabled(request, params.get<"id">().view(), body.get<"enabled">()), "调试设置已保存");
    }

    ruvia::task<ruvia::http_response> reorder(ruvia::buffered_context& c, const ReorderDevicesBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceService::reorder(request, body), "设备排序已保存");
    }

    // ---- 设备 ----
    ruvia::task<ruvia::http_response> list(ruvia::buffered_context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<DevicePageResponse>(c, co_await DeviceQueryService::list(request));
    }

    ruvia::task<ruvia::http_response> updateEventsScope(ruvia::buffered_context& c, const DeviceSessionParams& params, const DeviceEventsScopeBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceLiveQuery::updateScope(request, params.get<"sessionId">().view(), body), "ok");
    }

    ruvia::task<void> deviceEvents(ruvia::stream_context& c, const DeviceEventsQuery& events) {
        DeviceLiveQuery query;
        co_await query.serve(c, events);
    }

    ruvia::task<ruvia::http_response> options(ruvia::buffered_context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<DeviceOptionsResponse>(c, co_await DeviceQueryService::options(request));
    }

    ruvia::task<ruvia::http_response> detail(ruvia::buffered_context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<DeviceDetailResponse>(c, co_await DeviceDetailQuery::detail(request, params.get<"id">().view()));
    }

    ruvia::task<ruvia::http_response> history(ruvia::buffered_context& c, const DeviceIdParams& params, const DeviceHistoryQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondData(c, co_await DeviceHistoryService::list(request, params.get<"id">().view(), query));
    }

    ruvia::task<ruvia::http_response> create(ruvia::buffered_context& c, const CreateDeviceBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceService::create(request, body), "创建成功");
    }

    ruvia::task<ruvia::http_response> update(ruvia::buffered_context& c, const DeviceIdParams& params, const UpdateDeviceBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceService::update(request, params.get<"id">().view(), body), "更新成功");
    }

    ruvia::task<ruvia::http_response> remove(ruvia::buffered_context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceService::remove(request, params.get<"id">().view()), "删除成功");
    }

    ruvia::task<ruvia::http_response> shares(ruvia::buffered_context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<DeviceSharesResponse>(c, co_await DeviceShareService::list(request, params.get<"id">().view()));
    }

    ruvia::task<ruvia::http_response> shareTargets(ruvia::buffered_context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<DeviceShareTargetsResponse>(c, co_await DeviceShareService::targets(request, params.get<"id">().view()));
    }

    ruvia::task<ruvia::http_response> replaceShares(ruvia::buffered_context& c, const DeviceIdParams& params, const ReplaceDeviceSharesBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceShareService::replace(request, params.get<"id">().view(), body), "设备分享已更新");
    }

    // ---- 设备分组 ----

    ruvia::task<ruvia::http_response> groupShares(ruvia::buffered_context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<DeviceSharesResponse>(c, co_await DeviceShareService::listGroup(request, params.get<"id">().view()));
    }

    ruvia::task<ruvia::http_response> groupShareTargets(ruvia::buffered_context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<DeviceShareTargetsResponse>(c, co_await DeviceShareService::groupTargets(request, params.get<"id">().view()));
    }

    ruvia::task<ruvia::http_response> replaceGroupShares(ruvia::buffered_context& c, const DeviceIdParams& params, const ReplaceDeviceSharesBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceShareService::replaceGroup(request, params.get<"id">().view(), body), "设备分组分享已更新");
    }

    ruvia::task<ruvia::http_response> groupCreate(ruvia::buffered_context& c, const CreateDeviceGroupBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceGroupService::create(request, body), "创建成功");
    }

    ruvia::task<ruvia::http_response> groupUpdate(ruvia::buffered_context& c, const DeviceIdParams& params, const UpdateDeviceGroupBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceGroupService::update(request, params.get<"id">().view(), body), "更新成功");
    }

    ruvia::task<ruvia::http_response> groupRemove(ruvia::buffered_context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeviceGroupService::remove(request, params.get<"id">().view()), "删除成功");
    }
};

class ModbusDeviceController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/modbus-server", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(ModbusDeviceController)
    RUVIA_GET("/devices", devices, service::middleware::PermissionMiddleware<"iot:device:query">);
    RUVIA_GET("/devices/:id/points", points, service::middleware::PermissionMiddleware<"iot:device:query">, ruvia::path_model<DeviceIdParams>);
    RUVIA_GET("/events", events, service::middleware::PermissionMiddleware<"iot:device:query">, ruvia::query_model<ModbusDevicesQuery>);
    RUVIA_GET("/commands/events", commandEvents, service::middleware::PermissionMiddleware<"iot:device:query">, service::middleware::PermissionMiddleware<"iot:device:command">, ruvia::query_model<service::command::ModbusCommandEventsQuery>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> devices(ruvia::buffered_context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<DeviceOptionsResponse>(c, co_await DeviceQueryService::options(request));
    }

    ruvia::task<ruvia::http_response> points(ruvia::buffered_context& c, const DeviceIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOk<ModbusPointsResponse>(c, co_await DeviceDetailQuery::modbusPoints(request, params.get<"id">().view()));
    }

    ruvia::task<void> events(ruvia::stream_context& c, const ModbusDevicesQuery& query) {
        return ModbusDeviceLiveQuery::serve(c, query);
    }

    ruvia::task<void> commandEvents(ruvia::stream_context& c, const service::command::ModbusCommandEventsQuery& query) {
        return ModbusDeviceLiveQuery::serveCommands(c, query);
    }
};

} // namespace service::device
