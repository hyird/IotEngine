#pragma once

#include <optional>
#include <string>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/modules/system/role/role.service.h"
#include "service/modules/system/role/role.types.h"

namespace service::role {

class RoleController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/roles", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(RoleController)
    RUVIA_GET("/", list, service::middleware::PermissionMiddleware<"system:role:query">, ruvia::query_model<RoleListQuery>);
    RUVIA_GET("/options", options, service::middleware::PermissionMiddleware<"system:user:query">);
    RUVIA_POST("/", create, service::middleware::PermissionMiddleware<"system:role:add">, ruvia::json_body<CreateRoleBody>);
    RUVIA_PUT("/:id", update, service::middleware::PermissionMiddleware<"system:role:edit">, ruvia::path_model<RoleIdParams>, ruvia::json_body<UpdateRoleBody>);
    RUVIA_DELETE("/:id", remove, service::middleware::PermissionMiddleware<"system:role:delete">, ruvia::path_model<RoleIdParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> list(ruvia::context& c, const RoleListQuery& query) {
        const auto keyword = query.get<"keyword">()
            ? std::optional<std::string_view>(query.get<"keyword">()->view())
            : std::nullopt;
        const auto status = query.get<"status">()
            ? std::optional<std::string_view>(query.get<"status">()->view())
            : std::nullopt;
        co_return c.json(service::common::ok<RolePageResponse>(co_await RoleService::instance().list(c, query.get<"page">(), query.get<"pageSize">(), keyword, status)));
    }

    ruvia::task<ruvia::http_response> options(ruvia::context& c) {
        co_return c.json(service::common::ok<RoleOptionsResponse>(co_await RoleService::instance().options(c)));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c, const CreateRoleBody& body) {
        const auto principal = service::middleware::requireAuth(c);
        co_await RoleService::instance().create(c, body, principal.userId);
        co_return c.json(service::common::operation("创建成功"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c, const RoleIdParams& params, const UpdateRoleBody& body) {
        const auto principal = service::middleware::requireAuth(c);
        co_await RoleService::instance().update(c, params.get<"id">().view(), body, principal.userId);
        co_return c.json(service::common::operation("更新成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c, const RoleIdParams& params) {
        const auto principal = service::middleware::requireAuth(c);
        co_await RoleService::instance().remove(c, params.get<"id">().view(), principal.userId);
        co_return c.json(service::common::operation("删除成功"));
    }
};

} // namespace service::role
