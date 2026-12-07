#pragma once

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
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
    ruvia::task<ruvia::http_response> list(ruvia::context& c, const UserListQuery& query) {
        const auto page = query.get<"page">();
        const auto pageSize = query.get<"pageSize">();
        const auto keyword = query.get<"keyword">()
            ? std::optional<std::string_view>(query.get<"keyword">()->view())
            : std::nullopt;
        const auto status = query.get<"status">()
            ? std::optional<std::string_view>(query.get<"status">()->view())
            : std::nullopt;
        co_return c.json(service::common::ok<UserPageResponse>(co_await UserService::instance().list(c, page, pageSize, keyword, status)));
    }

    ruvia::task<ruvia::http_response> options(ruvia::context& c, const UserOptionsQuery& query) {
        const auto keyword = query.get<"keyword">()
            ? std::optional<std::string_view>(query.get<"keyword">()->view())
            : std::nullopt;
        co_return c.json(service::common::ok<UserOptionsResponse>(co_await UserService::instance().options(c, keyword)));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c, const CreateUserBody& body) {
        const auto principal = service::middleware::requireAuth(c);
        co_await UserService::instance().create(c, body, principal.userId);
        co_return c.json(service::common::operation("创建成功"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c, const UserIdParams& params, const UpdateUserBody& body) {
        const auto principal = service::middleware::requireAuth(c);
        co_await UserService::instance().update(c, params.get<"id">().view(), body, principal.userId);
        co_return c.json(service::common::operation("更新成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c, const UserIdParams& params) {
        const auto principal = service::middleware::requireAuth(c);
        co_await UserService::instance().remove(c, params.get<"id">().view(), principal.userId);
        co_return c.json(service::common::operation("删除成功"));
    }
};

} // namespace service::user
