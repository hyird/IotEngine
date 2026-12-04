#pragma once
#include <ruvia/model_binding.h>
#include <ruvia/controller.h>
#include <string>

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
    ruvia::task<ruvia::http_response> rules(ruvia::context& c, const SyncListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<SyncRulePageResponse>(co_await SyncRuleService::instance().list(request, query)));
    }

    ruvia::task<ruvia::http_response> points(ruvia::context& c, const SyncPointQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json(service::common::ok<SyncPointsResponse>(co_await SyncRuleService::instance().points(request, query.get<"deviceId">().view())));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c, const SyncRuleInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await SyncRuleService::instance().create(request, body);
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c, const SyncIdParams& params, const SyncRuleInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await SyncRuleService::instance().update(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c, const SyncIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await SyncRuleService::instance().remove(request, params.get<"id">().view());
        co_return c.json(service::common::operation("操作成功"));
    }
};
} // namespace service::sync
