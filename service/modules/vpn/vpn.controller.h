#pragma once

#include <optional>
#include <string_view>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/middleware/auth.h"
#include "service/middleware/live/live.stream.h"
#include "service/middleware/permission.h"
#include "service/middleware/request_context.h"
#include "service/middleware/validation.h"
#include "service/modules/vpn/desktop/config.service.h"
#include "service/modules/vpn/desktop/desktop.service.h"
#include "service/modules/vpn/live/live.query.h"
#include "service/modules/vpn/network/network.service.h"
#include "service/modules/vpn/peer/peer.service.h"
#include "service/modules/vpn/route/route.service.h"
#include "service/modules/vpn/vpn.types.h"
#include "service/utils/json.h"

namespace service::vpn {
class VpnController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/vpn", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(VpnController)
    RUVIA_GET("/networks", listNetworks, service::middleware::PermissionMiddleware<"iot:vpn:query">, ruvia::query_model<VpnListQuery>);
    RUVIA_PATCH("/routes/:id", updateRoute, service::middleware::PermissionMiddleware<"iot:vpn:edit">, ruvia::path_model<VpnIdParams>, service::middleware::ValidationErrorCodeMiddleware<21001>, ruvia::json_body<VpnRoutePatchBody>);
    RUVIA_POST("/peers", createPeer, service::middleware::PermissionMiddleware<"iot:vpn:add">, service::middleware::ValidationErrorCodeMiddleware<21001>, ruvia::json_body<VpnPeerBody>);
    RUVIA_POST("/peers/:id/revoke", revokePeer, service::middleware::PermissionMiddleware<"iot:vpn:revoke">, ruvia::path_model<VpnIdParams>);
    RUVIA_POST("/peers/:id/sync", syncPeer, service::middleware::PermissionMiddleware<"iot:vpn:edit">, ruvia::path_model<VpnIdParams>);
    RUVIA_GET("/desktop/devices", desktopDevices, service::middleware::PermissionMiddleware<"iot:vpn:query">, service::middleware::PermissionMiddleware<"iot:vpn:enroll">, service::middleware::PermissionMiddleware<"iot:edge:query">);
    RUVIA_POST("/desktop/peers", desktopCreatePeer, service::middleware::PermissionMiddleware<"iot:vpn:query">, service::middleware::PermissionMiddleware<"iot:vpn:enroll">, service::middleware::PermissionMiddleware<"iot:edge:query">, service::middleware::ValidationErrorCodeMiddleware<21001>, ruvia::json_body<VpnDesktopPeerBody>);
    RUVIA_PATCH("/desktop/peers/:id", desktopUpdatePeer, service::middleware::PermissionMiddleware<"iot:vpn:query">, service::middleware::PermissionMiddleware<"iot:vpn:enroll">, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<VpnIdParams>, service::middleware::ValidationErrorCodeMiddleware<21001>, ruvia::json_body<VpnDesktopSelectionBody>);
    RUVIA_GET("/desktop/peers/:id/config/events", desktopPeerConfigEvents, service::middleware::PermissionMiddleware<"iot:vpn:query">, service::middleware::PermissionMiddleware<"iot:vpn:enroll">, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<VpnIdParams>);
    RUVIA_GET("/desktop/peers/:id/config", desktopPeerConfig, service::middleware::PermissionMiddleware<"iot:vpn:query">, service::middleware::PermissionMiddleware<"iot:vpn:enroll">, service::middleware::PermissionMiddleware<"iot:edge:query">, ruvia::path_model<VpnIdParams>);
    RUVIA_DELETE("/desktop/peers/:id", desktopDeletePeer, service::middleware::PermissionMiddleware<"iot:vpn:enroll">, ruvia::path_model<VpnIdParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> listNetworks(ruvia::context& c, const VpnListQuery& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto keyword = body.get<"keyword">() ? std::optional<std::string_view>(body.get<"keyword">()->view()) : std::nullopt;
        const auto status = body.get<"status">() ? std::optional<std::string_view>(body.get<"status">()->view()) : std::nullopt;
        co_return c.json_raw(service::middleware::dataJson(co_await VpnNetworkService::list(request, body.get<"page">(), body.get<"pageSize">(), keyword, status)));
    }

    ruvia::task<ruvia::http_response> updateRoute(ruvia::context& c, const VpnIdParams& params, const VpnRoutePatchBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await VpnRouteService::update(request, params.get<"id">().view(), body);
        co_return c.json_raw(service::middleware::dataJson("null"));
    }

    ruvia::task<ruvia::http_response> createPeer(ruvia::context& c, const VpnPeerBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto id = co_await VpnPeerService::create(request, body);
        co_return c.json_raw(service::middleware::dataJson("{\"id\":" + service::utils::jsonQuoted(id) + "}"));
    }

    ruvia::task<ruvia::http_response> revokePeer(ruvia::context& c, const VpnIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await VpnPeerService::revoke(request, params.get<"id">().view());
        co_return c.json_raw(service::middleware::dataJson("null"));
    }

    ruvia::task<ruvia::http_response> syncPeer(ruvia::context& c, const VpnIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await VpnPeerService::sync(request, params.get<"id">().view());
        co_return c.json_raw(service::middleware::dataJson("null"));
    }

    ruvia::task<ruvia::http_response> desktopDevices(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await VpnDesktopConfigService::devices(request)));
    }

    ruvia::task<ruvia::http_response> desktopCreatePeer(ruvia::context& c, const VpnDesktopPeerBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await VpnDesktopService::enroll(request, body)));
    }

    ruvia::task<ruvia::http_response> desktopUpdatePeer(ruvia::context& c, const VpnIdParams& params, const VpnDesktopSelectionBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await VpnDesktopService::updateSelection(request, params.get<"id">().view(), body)));
    }

    ruvia::task<ruvia::http_response> desktopPeerConfig(ruvia::context& c, const VpnIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto config = co_await VpnDesktopConfigService::config(request, params.get<"id">().view());
        co_return c.json_raw(service::middleware::dataJson(config.document));
    }

    ruvia::task<void> desktopPeerConfigEvents(ruvia::context& c, const VpnIdParams& params) {
        VpnDesktopLiveQuery query(params.get<"id">().view());
        co_await query.serve(service::middleware::EventStreamRequest{ c }, service::middleware::requireAuth(c).userId);
    }

    ruvia::task<ruvia::http_response> desktopDeletePeer(ruvia::context& c, const VpnIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await VpnDesktopService::revoke(request, params.get<"id">().view());
        co_return c.json_raw(service::middleware::dataJson("null"));
    }
};
} // namespace service::vpn
