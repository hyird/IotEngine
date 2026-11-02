#pragma once
#include <string>

#include <ruvia/web/controller.h>

#include "service/common/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/middleware/validation.h"
#include "service/modules/sync/sync.service.h"
#include "service/modules/sync/sync.types.h"

namespace service::sync {
class SyncController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/sync", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(SyncController)
    RUVIA_GET("/rules", rules, service::middleware::PermissionMiddleware<"iot:sync:query">, service::middleware::ValidationErrorCodeMiddleware<kSyncValidationError>, ruvia::query_model<SyncListQuery>);
    RUVIA_GET("/points", points, service::middleware::PermissionMiddleware<"iot:sync:query">, service::middleware::ValidationErrorCodeMiddleware<kSyncValidationError>, ruvia::query_model<SyncPointQuery>);
    RUVIA_POST("/rules", create, service::middleware::PermissionMiddleware<"iot:sync:add">, service::middleware::ValidationErrorCodeMiddleware<kSyncValidationError>, ruvia::json_body<SyncRuleInput>);
    RUVIA_PUT("/rules/:id", update, service::middleware::PermissionMiddleware<"iot:sync:edit">, ruvia::path_model<SyncIdParams>, service::middleware::ValidationErrorCodeMiddleware<kSyncValidationError>, ruvia::json_body<SyncRuleInput>);
    RUVIA_DELETE("/rules/:id", remove, service::middleware::PermissionMiddleware<"iot:sync:delete">, ruvia::path_model<SyncIdParams>);
    RUVIA_ROUTES_END

  private:
    static std::string id(ruvia::context& c) { return std::string(c.req().validated<SyncIdParams>().get<"id">().view()); }

    ruvia::task<ruvia::http_response> rules(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<SyncRulePageResponse>(request, co_await SyncRuleService::instance().list(request, c.req().validated<SyncListQuery>())));
    }

    ruvia::task<ruvia::http_response> points(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<SyncPointsResponse>(request, co_await SyncRuleService::instance().points(request, c.req().validated<SyncPointQuery>().get<"deviceId">().view())));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await SyncRuleService::instance().create(request, c.req().validated<SyncRuleInput>());
        co_return c.json(service::common::operation(c, "操作成功"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await SyncRuleService::instance().update(request, id(c), c.req().validated<SyncRuleInput>());
        co_return c.json(service::common::operation(c, "操作成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await SyncRuleService::instance().remove(request, id(c));
        co_return c.json(service::common::operation(c, "操作成功"));
    }
};
} // namespace service::sync
