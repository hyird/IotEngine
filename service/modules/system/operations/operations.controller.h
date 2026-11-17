#pragma once

#include <controller.h>
#include <http_status.h>
#include <string>
#include <string_view>
#include <utility>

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
    ruvia::task<ruvia::http_response> live(ruvia::context& context) {
        auto response = context.body(ruvia::static_text("{\"status\":\"alive\"}"));
        response.header("Content-Type", "application/json; charset=UTF-8");
        co_return response;
    }

    ruvia::task<ruvia::http_response> ready(ruvia::context& context) {
        auto result = co_await OperationsService::readiness(context);
        auto response = context.body(std::move(result.json), { .status_ = result.ready ? ruvia::http_status::ok : ruvia::http_status::service_unavailable });
        response.header("Content-Type", "application/json; charset=UTF-8");
        co_return response;
    }

    ruvia::task<ruvia::http_response> metrics(ruvia::context& context) {
        auto text = co_await OperationsService::metrics(context);
        auto response = context.body(std::move(text));
        response.header("Content-Type", "text/plain; version=0.0.4; charset=UTF-8");
        co_return response;
    }
};

} // namespace service::system
