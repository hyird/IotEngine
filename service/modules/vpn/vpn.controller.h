#pragma once
#include <controller.h>
#include <memory>
#include <set>
#include <string>
#include <task_scope.h>

#include "service/common/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/live.h"
#include "service/middleware/permission.h"
#include "service/middleware/validation.h"
#include "service/modules/vpn/vpn.service.h"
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
    ruvia::task<ruvia::http_response> listNetworks(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& body = c.req().validated<VpnListQuery>();
        const auto keyword = body.get<"keyword">() ? std::optional<std::string>(body.get<"keyword">()->view()) : std::nullopt;
        const auto status = body.get<"status">() ? std::optional<std::string>(body.get<"status">()->view()) : std::nullopt;
        const auto payload = service::middleware::dataJson(co_await VpnService::instance().networks(request, *body.get<"page">(), *body.get<"pageSize">(), keyword, status));
        const ruvia::http_header_view responseHeaders43[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders43 });
    }

    ruvia::task<ruvia::http_response> updateRoute(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& body = c.req().validated<VpnRoutePatchBody>();
        co_await VpnService::instance().updateRoute(request, c.req().validated<VpnIdParams>().get<"id">().view(), body);
        const auto payload = service::middleware::dataJson("null");
        const ruvia::http_header_view responseHeaders51[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders51 });
    }

    ruvia::task<ruvia::http_response> createPeer(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& body = c.req().validated<VpnPeerBody>();
        const auto id = co_await VpnService::instance().createPeer(request, body);
        const auto payload = service::middleware::dataJson("{\"id\":" + service::utils::jsonQuoted(id) + "}");
        const ruvia::http_header_view responseHeaders59[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders59 });
    }

    ruvia::task<ruvia::http_response> revokePeer(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await VpnService::instance().revokePeer(request, c.req().validated<VpnIdParams>().get<"id">().view());
        const auto payload = service::middleware::dataJson("null");
        const ruvia::http_header_view responseHeaders66[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders66 });
    }

    ruvia::task<ruvia::http_response> syncPeer(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await VpnService::instance().syncPeer(request, c.req().validated<VpnIdParams>().get<"id">().view());
        const auto payload = service::middleware::dataJson("null");
        const ruvia::http_header_view responseHeaders73[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders73 });
    }

    ruvia::task<ruvia::http_response> desktopDevices(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto payload = service::middleware::dataJson(co_await VpnService::instance().desktopDevices(request));
        const ruvia::http_header_view responseHeaders79[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders79 });
    }

    ruvia::task<ruvia::http_response> desktopCreatePeer(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& body = c.req().validated<VpnDesktopPeerBody>();
        const auto payload = service::middleware::dataJson(co_await VpnService::instance().desktopCreatePeer(request, body));
        const ruvia::http_header_view responseHeaders86[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders86 });
    }

    ruvia::task<ruvia::http_response> desktopUpdatePeer(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& body = c.req().validated<VpnDesktopSelectionBody>();
        const auto payload = service::middleware::dataJson(co_await VpnService::instance().desktopUpdatePeer(request, c.req().validated<VpnIdParams>().get<"id">().view(), body));
        const ruvia::http_header_view responseHeaders93[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders93 });
    }

    ruvia::task<ruvia::http_response> desktopPeerConfig(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto payload = service::middleware::dataJson(co_await VpnService::instance().desktopPeerConfig(request, c.req().validated<VpnIdParams>().get<"id">().view()));
        const ruvia::http_header_view responseHeaders99[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders99 });
    }

    ruvia::task<void> desktopPeerConfigEvents(ruvia::context& c) {
        const auto userId = service::middleware::requireAuth(c).userId;
        const std::string peerId(c.req().validated<VpnIdParams>().get<"id">().view());
        if (c.req().header("Accept").value_or("").find("text/event-stream") == std::string_view::npos) {
            service::common::fail(10002, "此接口需要 text/event-stream", 406);
        }
        service::middleware::RequestContext request(c, userId);
        co_await service::middleware::requirePermission(request, "iot:vpn:enroll");
        co_await service::middleware::requirePermission(request, "iot:edge:query");
        const auto connectionId = co_await VpnService::instance().openDesktopSession(request, peerId);
        ruvia::task_scope leases(c.worker());
        // Handle options replace tokens, so renewal keeps the request's cancellation.
        const ruvia::stop_group renewalStop({ c.stop_token(), leases.token() });
        std::exception_ptr failure;
        std::exception_ptr leaseFailure;
        auto renewLease = [&]() -> ruvia::task<void> {
            try {
                while (!leases.stop_requested() && !c.stop_token().stop_requested()) {
                    (void)co_await ruvia::sleep_for(c.worker(), std::chrono::seconds(15), leases.token());
                    if (leases.stop_requested() || c.stop_token().stop_requested()) {
                        break;
                    }
                    service::middleware::RequestContext renewal(c, userId, renewalStop.token());
                    // Redis resource maintenance only: no business query or edge traffic.
                    co_await VpnService::instance().renewDesktopSession(renewal, peerId, connectionId);
                }
            } catch (...) {
                leaseFailure = std::current_exception();
            }
        };
        leases.spawn(renewLease());

        // Ids the shown config depends on: the Peer's network (vpn ids) and its
        // selected Edge nodes (edge ids). Refreshed by every snapshot.
        struct Scope final {
            std::string networkId;
            std::set<std::string, std::less<>> edgeNodeIds;
        };

        auto scope = std::make_shared<Scope>();
        auto snapshot = [&peerId, scope](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
            co_await service::middleware::requirePermission(request, "iot:vpn:query");
            co_await service::middleware::requirePermission(request, "iot:vpn:enroll");
            co_await service::middleware::requirePermission(request, "iot:edge:query");
            auto config = co_await VpnService::instance().desktopPeerConfig(request, peerId);
            scope->networkId = co_await VpnService::instance().desktopPeerNetworkId(request, peerId);
            scope->edgeNodeIds.clear();
            const auto parsed = ruvia::json_value::parse(config).take_value();
            if (const auto ids = parsed.get<ruvia::array<ruvia::string>>("edgeNodeIds").value()) {
                for (const auto& id : *ids) {
                    scope->edgeNodeIds.emplace(id.view());
                }
            }
            co_return service::middleware::dataJson(config);
        };
        std::vector<service::middleware::LiveChannel> channels;
        channels.push_back({ "snapshot", { std::string(service::message::live::topic::kVpn), std::string(service::message::live::topic::kEdge) }, snapshot, [snapshot, scope](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
                                const auto hits = [&](std::string_view topic, auto&& contains) {
                                    const auto* ids = changes.find(topic);
                                    if (!ids) {
                                        return false;
                                    }
                                    if (!*ids) {
                                        return true;
                                    }
                                    for (const auto& id : **ids) {
                                        if (contains(id)) {
                                            return true;
                                        }
                                    }
                                    return false;
                                };
                                if (!hits(service::message::live::topic::kVpn, [&](const std::string& id) {
                                        return id == scope->networkId;
                                    }) &&
                                    !hits(service::message::live::topic::kEdge, [&](const std::string& id) {
                                        return scope->edgeNodeIds.contains(id);
                                    })) {
                                    co_return std::nullopt;
                                }
                                co_return co_await snapshot(request);
                            } });
        try {
            co_await service::middleware::serveLive(c, userId, std::move(channels), [&] {
                if (leaseFailure) {
                    std::rethrow_exception(leaseFailure);
                }
                (void)service::middleware::requireAuth(c);
            });
        } catch (...) {
            failure = std::current_exception();
        }
        leases.request_stop();
        co_await leases.join();
        // Cleanup must survive cancellation of the HTTP connection. Expiry is
        // the fallback if Redis or the API process itself is unavailable.
        try {
            // Empty tokens inherit request cancellation; an independent state
            // replaces it while the handle still observes Worker shutdown.
            ruvia::stop_source cleanupStop;
            service::middleware::RequestContext cleanup(c, userId, cleanupStop.token());
            co_await VpnService::instance().closeDesktopSession(cleanup, peerId, connectionId);
        } catch (...) {
            if (!failure) {
                failure = std::current_exception();
            }
        }
        if (failure) {
            std::rethrow_exception(failure);
        }
    }

    ruvia::task<ruvia::http_response> desktopDeletePeer(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await VpnService::instance().desktopDeletePeer(request, c.req().validated<VpnIdParams>().get<"id">().view());
        const auto payload = service::middleware::dataJson("null");
        const ruvia::http_header_view responseHeaders218[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders218 });
    }
};
} // namespace service::vpn
