#pragma once

#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include <ruvia/connection_info.h>
#include <ruvia/controller.h>
#include <ruvia/crypto.h>
#include <ruvia/db_installer.h>
#include <ruvia/http_status.h>
#include <ruvia/jwt.h>
#include <ruvia/redis_executor.h>

#include "service/common/http/http.h"
#include "service/common/observability/observability.port.h"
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
    static service::common::Result<void> checkInternalAccess(const ruvia::context& context) {
        const auto& metricsConfig = context.worker_state<service::common::InternalMetricsConfig>();
        const auto authorization = service::middleware::authorizationHeader(context);
        if (!authorization) {
            return service::common::err(authorization.error());
        }
        if (!authorization->empty()) {
            const auto token = ruvia::extract_bearer_token(*authorization);
            if (!token || metricsConfig.token.empty() ||
                !ruvia::constant_time_bytes_equal(*token, metricsConfig.token)) {
                return service::common::err(service::common::kTokenInvalidErrorCode, "内部访问令牌无效", 401);
            }
            return {};
        }
        const auto connection = context.connection();
        const auto peer = connection.remote().address().normalized_ipv4();
        const auto client = connection.client().address().normalized_ipv4();
        if (peer.is_loopback() && !connection.via_trusted_proxy() && client.is_loopback()) {
            return {};
        }
        return service::common::err(service::common::kPermissionDeniedErrorCode, "禁止外部访问内部端点", 403);
    }

    ruvia::task<ruvia::http_response> live(ruvia::buffered_context& context) {
        if (const auto access = checkInternalAccess(context); !access) {
            co_return service::common::errorResponse(context, access.error());
        }
        static const ruvia::shared_bytes body = [] {
            OperationsLiveness result;
            result.set<"status">("alive");
            return ruvia::shared_bytes(std::make_shared<const std::string>(ruvia::to_json(result)));
        }();
        co_return service::common::sharedJsonResponse(context, body);
    }

    ruvia::task<ruvia::http_response> ready(ruvia::buffered_context& context) {
        if (const auto access = checkInternalAccess(context); !access) {
            co_return service::common::errorResponse(context, access.error());
        }
        std::optional<ruvia::db_executor> database;
        std::optional<ruvia::redis_executor> redis;
        try {
            database.emplace(ruvia::db(context));
            redis.emplace(ruvia::redis(context));
        } catch (const std::exception&) {
            database.reset();
            redis.reset();
        }
        const auto result = co_await OperationsService::readiness(
            std::move(database),
            std::move(redis),
            context.worker_state<service::common::DiagnosticsPort>()
        );
        const auto status = result.get<"status">().view() == "not_ready" ? ruvia::http_status::service_unavailable : ruvia::http_status::ok;
        co_return context.json(result, { .status_ = status });
    }

    ruvia::task<ruvia::http_response> metrics(ruvia::buffered_context& context) {
        if (const auto access = checkInternalAccess(context); !access) {
            co_return service::common::errorResponse(context, access.error());
        }
        auto response = context.response_body(OperationsService::metrics(context.worker_state<service::common::DiagnosticsPort>()));
        response.header("Content-Type", "text/plain; version=0.0.4; charset=UTF-8");
        co_return response;
    }
};

} // namespace service::system
