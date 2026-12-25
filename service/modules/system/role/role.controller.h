#pragma once

#include <optional>
#include <string>

#include <ruvia/controller.h>
#include <ruvia/db_installer.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/middleware/request_context.h"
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
    ruvia::task<ruvia::http_response> list(ruvia::buffered_context& c, const RoleListQuery& query) {
        const auto keyword = query.get<"keyword">()
            ? std::optional<std::string_view>(query.get<"keyword">()->view())
            : std::nullopt;
        const auto status = query.get<"status">()
            ? std::optional<std::string_view>(query.get<"status">()->view())
            : std::nullopt;
        co_return service::common::respondOk<RolePageResponse>(c, co_await RoleService::list(ruvia::db(c), query.get<"page">(), query.get<"pageSize">(), keyword, status));
    }

    ruvia::task<ruvia::http_response> options(ruvia::buffered_context& c) {
        co_return c.json(service::common::ok<RoleOptionsResponse>(co_await RoleService::options(ruvia::db(c))));
    }

    ruvia::task<ruvia::http_response> create(ruvia::buffered_context& c, const CreateRoleBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await RoleService::create(request, body), "创建成功");
    }

    ruvia::task<ruvia::http_response> update(ruvia::buffered_context& c, const RoleIdParams& params, const UpdateRoleBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await RoleService::update(request, params.get<"id">().view(), body), "更新成功");
    }

    ruvia::task<ruvia::http_response> remove(ruvia::buffered_context& c, const RoleIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await RoleService::remove(request, params.get<"id">().view()), "删除成功");
    }
};

} // namespace service::role
