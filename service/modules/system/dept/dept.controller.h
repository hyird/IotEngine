#pragma once

#include <ruvia/model_binding.h>
#include <ruvia/controller.h>
#include <optional>
#include <string>

#include "service/common/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/modules/system/dept/dept.service.h"
#include "service/modules/system/dept/dept.types.h"

namespace service::dept {

class DeptController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/departments", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(DeptController)
    RUVIA_GET("/", list, service::middleware::PermissionMiddleware<"system:dept:query">, ruvia::query_model<DeptListQuery>);
    RUVIA_GET("/options", options, service::middleware::PermissionMiddleware<"system:dept:query">);
    RUVIA_POST("/", create, service::middleware::PermissionMiddleware<"system:dept:add">, ruvia::json_body<CreateDeptBody>);
    RUVIA_PUT("/:id", update, service::middleware::PermissionMiddleware<"system:dept:edit">, ruvia::path_model<DeptIdParams>, ruvia::json_body<UpdateDeptBody>);
    RUVIA_DELETE("/:id", remove, service::middleware::PermissionMiddleware<"system:dept:delete">, ruvia::path_model<DeptIdParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> list(ruvia::context& c, const DeptListQuery& query) {
        const auto keyword = query.get<"keyword">()
            ? std::optional<std::string_view>(query.get<"keyword">()->view())
            : std::nullopt;
        const auto status = query.get<"status">()
            ? std::optional<std::string_view>(query.get<"status">()->view())
            : std::nullopt;
        const auto parentId =
            query.get<"parentId">() ? std::optional<std::string_view>(query.get<"parentId">()->view())
                                    : std::nullopt;
        co_return c.json(service::common::ok<DeptPageResponse>(co_await DeptService::instance().list(c, query.get<"page">(), query.get<"pageSize">(), keyword, status, parentId)));
    }

    ruvia::task<ruvia::http_response> options(ruvia::context& c) {
        co_return c.json(service::common::ok<DeptOptionsResponse>(co_await DeptService::instance().options(c)));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c, const CreateDeptBody& body) {
        co_await DeptService::instance().create(c, body);
        co_return c.json(service::common::operation("创建成功"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c, const DeptIdParams& params, const UpdateDeptBody& body) {
        co_await DeptService::instance().update(c, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("更新成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c, const DeptIdParams& params) {
        co_await DeptService::instance().remove(c, params.get<"id">().view());
        co_return c.json(service::common::operation("删除成功"));
    }
};

} // namespace service::dept
