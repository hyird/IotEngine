#pragma once

#include <string_view>

#include <ruvia/controller.h>
#include <ruvia/fixed_string.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/request_context.h"

namespace service::middleware {

// 已认证请求或 SSE 事件查询按当前用户复核权限码；无权限时返回 403。
inline ruvia::task<service::common::Result<void>> requirePermission(RequestContext& request, std::string_view permission) {
    const auto port = authPort(request);
    if (!port) {
        co_return service::common::err(port.error());
    }
    co_return co_await (*port)->requirePermission(request, request.userId, permission);
}

template <ruvia::fixed_string Permission>
class PermissionMiddleware final {
  public:
    ruvia::task<void> invoke(ruvia::context& c, ruvia::next& next) {
        {
            const auto principal = tryRequireAuth(c);
            if (!principal) {
                c.respond(service::common::errorResponse(c, principal.error()));
                co_return;
            }
            RequestContext request(c, principal->userId);
            if (auto allowed = co_await requirePermission(request, Permission.view()); !allowed) {
                c.respond(service::common::errorResponse(c, allowed.error()));
                co_return;
            }
        }
        co_await next();
    }
};

} // namespace service::middleware
