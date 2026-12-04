#pragma once

#include <ruvia/controller.h>
#include <ruvia/http_status.h>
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
        co_return context.json_raw(ruvia::static_text("{\"status\":\"alive\"}"));
    }

    ruvia::task<ruvia::http_response> ready(ruvia::context& context) {
        auto result = co_await OperationsService::readiness(context);
        co_return context.json_raw(std::move(result.json), { .status_ = result.ready ? ruvia::http_status::ok : ruvia::http_status::service_unavailable });
    }

    ruvia::task<ruvia::http_response> metrics(ruvia::context& context) {
        auto text = co_await OperationsService::metrics(context);
        auto response = context.body(std::move(text));
        response.header("Content-Type", "text/plain; version=0.0.4; charset=UTF-8");
        co_return response;
    }
};

} // namespace service::system
