#pragma once

#include <utility>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/middleware/validation.h"
#include "service/modules/link/debug/debug.service.h"
#include "service/modules/link/link.service.h"
#include "service/modules/link/link.types.h"
#include "service/modules/link/live/live.query.h"
#include "service/modules/link/public_ip/public_ip.service.h"
#include "service/modules/link/query/query.service.h"

namespace service::link {

class LinkController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/links", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(LinkController)
    RUVIA_GET("/events", linkEvents, service::middleware::PermissionMiddleware<"iot:link:query">, ruvia::query_model<LinkListQuery>, ruvia::query_model<LinkEventsQuery>);
    RUVIA_PUT("/events/:sessionId", updateEventsScope, service::middleware::PermissionMiddleware<"iot:link:query">, ruvia::path_model<LinkSessionParams>, ruvia::json_body<LinkEventsScopeBody>);
    RUVIA_PUT("/:id/debug", setDebug, service::middleware::PermissionMiddleware<"iot:link:edit">, ruvia::path_model<LinkIdParams>, ruvia::json_body<LinkDebugBody>);
    RUVIA_GET("/", list, service::middleware::PermissionMiddleware<"iot:link:query">, ruvia::query_model<LinkListQuery>);
    RUVIA_GET("/enums", enums, service::middleware::PermissionMiddleware<"iot:link:query">);
    RUVIA_GET("/public-ip", publicIp, service::middleware::PermissionMiddleware<"iot:link:query">);
    RUVIA_POST("/", create, service::middleware::PermissionMiddleware<"iot:link:add">, service::middleware::ValidationErrorCodeMiddleware<10001, "name", 15002, "too_small">, ruvia::json_body<SaveLinkBody>);
    RUVIA_PUT("/:id", update, service::middleware::PermissionMiddleware<"iot:link:edit">, ruvia::path_model<LinkIdParams>, service::middleware::ValidationErrorCodeMiddleware<10001, "name", 15002, "too_small">, ruvia::json_body<SaveLinkBody>);
    RUVIA_DELETE("/:id", remove, service::middleware::PermissionMiddleware<"iot:link:delete">, ruvia::path_model<LinkIdParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> setDebug(ruvia::context& c, const LinkIdParams& params, const LinkDebugBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkDebugService::setEnabled(request, params.get<"id">().view(), body.get<"enabled">());
        co_return c.json(service::common::operation("调试设置已保存"));
    }

    ruvia::task<ruvia::http_response> list(ruvia::context& c, const LinkListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const LinkFilter filter(query);
        co_return c.json(service::common::ok<LinkPageResponse>(co_await LinkQueryService::list(request, filter)));
    }

    ruvia::task<ruvia::http_response> updateEventsScope(ruvia::context& c, const LinkSessionParams& params, const LinkEventsScopeBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkLiveQuery::updateScope(request, params.get<"sessionId">().view(), body);
        co_return c.json(service::common::operation("ok"));
    }

    ruvia::task<void> linkEvents(ruvia::context& c, const LinkListQuery& query, const LinkEventsQuery& eventsQuery) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkLiveQuery::serve(request, query, eventsQuery);
    }

    ruvia::task<ruvia::http_response> enums(ruvia::context& c) {
        (void)service::middleware::requireAuth(c);
        co_return c.json(service::common::ok<LinkEnumsResponse>(LinkQueryService::enums()));
    }

    ruvia::task<ruvia::http_response> publicIp(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        PublicIpDto result{};
        result.set<"ip">(co_await PublicIpService::lookup(request));
        co_return c.json(service::common::ok<PublicIpResponse>(std::move(result)));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c, const SaveLinkBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::create(request, body);
        co_return c.json(service::common::operation("创建成功"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c, const LinkIdParams& params, const SaveLinkBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::update(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("更新成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c, const LinkIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await LinkService::remove(request, params.get<"id">().view());
        co_return c.json(service::common::operation("删除成功"));
    }
};

} // namespace service::link
