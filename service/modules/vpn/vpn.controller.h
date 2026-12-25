#pragma once

#include <optional>
#include <string_view>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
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
    ruvia::task<ruvia::http_response> listNetworks(ruvia::buffered_context& c, const VpnListQuery& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto keyword = body.get<"keyword">() ? std::optional<std::string_view>(body.get<"keyword">()->view()) : std::nullopt;
        const auto status = body.get<"status">() ? std::optional<std::string_view>(body.get<"status">()->view()) : std::nullopt;
        co_return service::common::respondData(c, co_await VpnNetworkService::list(request, body.get<"page">(), body.get<"pageSize">(), keyword, status));
    }

    ruvia::task<ruvia::http_response> updateRoute(ruvia::buffered_context& c, const VpnIdParams& params, const VpnRoutePatchBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (auto result = co_await VpnRouteService::update(request, params.get<"id">().view(), body); !result) {
            co_return service::common::errorResponse(c, result.error());
        }
        co_return c.json(service::common::dataResponse(ruvia::json_value{}));
    }

    ruvia::task<ruvia::http_response> createPeer(ruvia::buffered_context& c, const VpnPeerBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto id = co_await VpnPeerService::create(request, body);
        if (!id) {
            co_return service::common::errorResponse(c, id.error());
        }
        VpnIdParams peer;
        peer.set<"id">(std::move(*id));
        co_return c.json(service::common::dataResponse(std::move(peer)));
    }

    ruvia::task<ruvia::http_response> revokePeer(ruvia::buffered_context& c, const VpnIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (auto result = co_await VpnPeerService::revoke(request, params.get<"id">().view()); !result) {
            co_return service::common::errorResponse(c, result.error());
        }
        co_return c.json(service::common::dataResponse(ruvia::json_value{}));
    }

    ruvia::task<ruvia::http_response> syncPeer(ruvia::buffered_context& c, const VpnIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (auto result = co_await VpnPeerService::sync(request, params.get<"id">().view()); !result) {
            co_return service::common::errorResponse(c, result.error());
        }
        co_return c.json(service::common::dataResponse(ruvia::json_value{}));
    }

    ruvia::task<ruvia::http_response> desktopDevices(ruvia::buffered_context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondData(c, co_await VpnDesktopConfigService::devices(request));
    }

    ruvia::task<ruvia::http_response> desktopCreatePeer(ruvia::buffered_context& c, const VpnDesktopPeerBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondData(c, co_await VpnDesktopService::enroll(request, body));
    }

    ruvia::task<ruvia::http_response> desktopUpdatePeer(ruvia::buffered_context& c, const VpnIdParams& params, const VpnDesktopSelectionBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondData(c, co_await VpnDesktopService::updateSelection(request, params.get<"id">().view(), body));
    }

    ruvia::task<ruvia::http_response> desktopPeerConfig(ruvia::buffered_context& c, const VpnIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        auto config = co_await VpnDesktopConfigService::config(request, params.get<"id">().view());
        if (!config) {
            co_return service::common::errorResponse(c, config.error());
        }
        co_return c.json(service::common::dataResponse(std::move(config->document)));
    }

    ruvia::task<void> desktopPeerConfigEvents(ruvia::stream_context& c, const VpnIdParams& params) {
        auto live = service::middleware::EventStreamRequest::negotiate(c);
        if (!live) {
            c.respond(service::common::errorResponse(c, live.error()));
            co_return;
        }
        VpnDesktopLiveQuery query(params.get<"id">().view());
        co_await query.serve(std::move(*live), service::middleware::requireAuth(c).userId);
    }

    ruvia::task<ruvia::http_response> desktopDeletePeer(ruvia::buffered_context& c, const VpnIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        if (auto result = co_await VpnDesktopService::revoke(request, params.get<"id">().view()); !result) {
            co_return service::common::errorResponse(c, result.error());
        }
        co_return c.json(service::common::dataResponse(ruvia::json_value{}));
    }
};
} // namespace service::vpn
