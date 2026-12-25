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
    ruvia::task<ruvia::http_response> list(ruvia::buffered_context& c, const DeptListQuery& query) {
        const auto keyword = query.get<"keyword">()
            ? std::optional<std::string_view>(query.get<"keyword">()->view())
            : std::nullopt;
        const auto status = query.get<"status">()
            ? std::optional<std::string_view>(query.get<"status">()->view())
            : std::nullopt;
        const auto parentId =
            query.get<"parentId">() ? std::optional<std::string_view>(query.get<"parentId">()->view())
                                    : std::nullopt;
        co_return service::common::respondOk<DeptPageResponse>(c, co_await DeptService::list(ruvia::db(c), query.get<"page">(), query.get<"pageSize">(), keyword, status, parentId));
    }

    ruvia::task<ruvia::http_response> options(ruvia::buffered_context& c) {
        co_return c.json(service::common::ok<DeptOptionsResponse>(co_await DeptService::options(ruvia::db(c))));
    }

    ruvia::task<ruvia::http_response> create(ruvia::buffered_context& c, const CreateDeptBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeptService::create(request, body), "创建成功");
    }

    ruvia::task<ruvia::http_response> update(ruvia::buffered_context& c, const DeptIdParams& params, const UpdateDeptBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeptService::update(request, params.get<"id">().view(), body), "更新成功");
    }

    ruvia::task<ruvia::http_response> remove(ruvia::buffered_context& c, const DeptIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await DeptService::remove(request, params.get<"id">().view()), "删除成功");
    }
};

} // namespace service::dept
