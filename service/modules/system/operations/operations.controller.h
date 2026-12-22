#pragma once

#include <string>
#include <string_view>
#include <utility>

#include <ruvia/controller.h>
#include <ruvia/crypto.h>
#include <ruvia/http_status.h>
#include <ruvia/jwt.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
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
        const auto& metricsConfig = context.worker_state<service::common::InternalMetricsConfig>();
        const auto authorization = service::middleware::authorizationHeader(context);
        if (!authorization.empty()) {
            const auto token = ruvia::extract_bearer_token(authorization);
            if (!token || metricsConfig.token.empty() ||
                !ruvia::constant_time_bytes_equal(*token, metricsConfig.token)) {
                service::common::fail(service::common::kTokenInvalidErrorCode, "内部访问令牌无效", 401);
            }
            return;
        }
        const auto connection = context.connection();
        const auto peer = connection.remote().address().normalized_ipv4();
        const auto client = connection.client().address().normalized_ipv4();
        if (peer.is_loopback() && !connection.via_trusted_proxy() && client.is_loopback()) {
            return;
        }
        service::common::fail(service::common::kPermissionDeniedErrorCode, "禁止外部访问内部端点", 403);
    }

    ruvia::task<ruvia::http_response> live(ruvia::context& context) {
        requireInternalAccess(context);
        OperationsLiveness result;
        result.set<"status">("alive");
        co_return context.json(result);
    }

    ruvia::task<ruvia::http_response> ready(ruvia::context& context) {
        requireInternalAccess(context);
        const auto result = co_await OperationsService::readiness(context);
        const auto status = result.get<"status">().view() == "not_ready" ? ruvia::http_status::service_unavailable : ruvia::http_status::ok;
        co_return context.json(result, { .status_ = status });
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
