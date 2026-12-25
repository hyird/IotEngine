#pragma once

#include <ruvia/controller.h>
#include <ruvia/db_installer.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/middleware/request_context.h"
#include "service/modules/system/user/user.service.h"
#include "service/modules/system/user/user.types.h"

namespace service::user {

class UserController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/users", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(UserController)
    RUVIA_GET("/", list, service::middleware::PermissionMiddleware<"system:user:query">, ruvia::query_model<UserListQuery>);
    RUVIA_GET("/options", options, service::middleware::PermissionMiddleware<"system:user:query">, ruvia::query_model<UserOptionsQuery>);
    RUVIA_POST("/", create, service::middleware::PermissionMiddleware<"system:user:add">, ruvia::json_body<CreateUserBody>);
    RUVIA_PUT("/:id", update, service::middleware::PermissionMiddleware<"system:user:edit">, ruvia::path_model<UserIdParams>, ruvia::json_body<UpdateUserBody>);
    RUVIA_DELETE("/:id", remove, service::middleware::PermissionMiddleware<"system:user:delete">, ruvia::path_model<UserIdParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> list(ruvia::buffered_context& c, const UserListQuery& query) {
        const auto page = query.get<"page">();
        const auto pageSize = query.get<"pageSize">();
        const auto keyword = query.get<"keyword">()
            ? std::optional<std::string_view>(query.get<"keyword">()->view())
            : std::nullopt;
        const auto status = query.get<"status">()
            ? std::optional<std::string_view>(query.get<"status">()->view())
            : std::nullopt;
        co_return service::common::respondOk<UserPageResponse>(c, co_await UserService::list(ruvia::db(c), page, pageSize, keyword, status));
    }

    ruvia::task<ruvia::http_response> options(ruvia::buffered_context& c, const UserOptionsQuery& query) {
        const auto keyword = query.get<"keyword">()
            ? std::optional<std::string_view>(query.get<"keyword">()->view())
            : std::nullopt;
        co_return c.json(service::common::ok<UserOptionsResponse>(co_await UserService::options(ruvia::db(c), keyword)));
    }

    ruvia::task<ruvia::http_response> create(ruvia::buffered_context& c, const CreateUserBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await UserService::create(request, body), "创建成功");
    }

    ruvia::task<ruvia::http_response> update(ruvia::buffered_context& c, const UserIdParams& params, const UpdateUserBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await UserService::update(request, params.get<"id">().view(), body), "更新成功");
    }

    ruvia::task<ruvia::http_response> remove(ruvia::buffered_context& c, const UserIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await UserService::remove(request, params.get<"id">().view()), "删除成功");
    }
};

} // namespace service::user
