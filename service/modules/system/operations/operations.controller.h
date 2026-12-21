#pragma once

#include <string>
#include <string_view>
#include <utility>

#include <ruvia/controller.h>
#include <ruvia/crypto.h>
#include <ruvia/http_status.h>
#include <ruvia/jwt.h>

#include "service/common/http.h"
#include "service/modules/system/operations/operations.service.h"

namespace service::system {

class OperationsController final {
  public:
    RUVIA_CONTROLLER_GROUP("/internal")
    RUVIA_ROUTES_BEGIN(OperationsController)
    RUVIA_GET("/health/live", live);
    RUVIA_GET("/health/ready", ready);
    RUVIA_GET("/metrics", metrics);
    RUVIA_ROUTES_END

  private:
    static void requireInternalAccess(const ruvia::context& context) {
        const auto& resolver = context.worker_state<service::common::ClientIpResolver>();
        const auto authorization = context.request().header("Authorization");
        if (authorization && !authorization->empty()) {
            const auto token = ruvia::extract_bearer_token(*authorization);
            if (!token || resolver.internalMetricsToken.empty() ||
                !ruvia::constant_time_bytes_equal(*token, resolver.internalMetricsToken)) {
                service::common::fail(service::common::kTokenInvalidErrorCode, "内部访问令牌无效", 401);
            }
            return;
        }
        const auto peer = context.connection().client().address().normalized_ipv4();
        const auto resolved = service::common::resolveClientIp(context);
        if (peer.is_loopback() && !resolved.from_forwarded_header_ && resolved.address().is_loopback()) {
            return;
        }
        service::common::fail(service::common::kPermissionDeniedErrorCode, "禁止外部访问内部端点", 403);
    }

    ruvia::task<ruvia::http_response> live(ruvia::context& context) {
        requireInternalAccess(context);
        co_return context.json_raw(ruvia::static_text("{\"status\":\"alive\"}"));
    }

    ruvia::task<ruvia::http_response> ready(ruvia::context& context) {
        requireInternalAccess(context);
        auto result = co_await OperationsService::readiness(context);
        co_return context.json_raw(std::move(result.json), { .status_ = result.ready ? ruvia::http_status::ok : ruvia::http_status::service_unavailable });
    }

    ruvia::task<ruvia::http_response> metrics(ruvia::context& context) {
        requireInternalAccess(context);
        auto text = co_await OperationsService::metrics(context);
        auto response = context.response_body(std::move(text));
        response.header("Content-Type", "text/plain; version=0.0.4; charset=UTF-8");
        co_return response;
    }
};

} // namespace service::system
