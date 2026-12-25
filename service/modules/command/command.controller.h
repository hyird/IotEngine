#pragma once
#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/modules/command/command.service.h"
#include "service/modules/command/command.types.h"

namespace service::command {
inline ruvia::task<ruvia::http_response> submitDeviceCommand(ruvia::context& c, const CommandDeviceParams& params, const SubmitCommandBody& body) {
    service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
    co_return service::common::respondOk<DeviceCommandCreateResponse>(c, co_await CommandService::create(request, params.get<"id">().view(), body));
}

class CommandController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/devices", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(CommandController)
    RUVIA_POST("/:id/commands", create, service::middleware::PermissionMiddleware<"iot:device:command">, ruvia::path_model<CommandDeviceParams>, ruvia::json_body<SubmitCommandBody>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> create(ruvia::buffered_context& c, const CommandDeviceParams& params, const SubmitCommandBody& body) { return submitDeviceCommand(c, params, body); }
};

class ModbusCommandController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/modbus-server", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(ModbusCommandController)
    RUVIA_POST("/devices/:id/commands", create, service::middleware::PermissionMiddleware<"iot:device:query">, service::middleware::PermissionMiddleware<"iot:device:command">, ruvia::path_model<CommandDeviceParams>, ruvia::json_body<SubmitCommandBody>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> create(ruvia::buffered_context& c, const CommandDeviceParams& params, const SubmitCommandBody& body) { return submitDeviceCommand(c, params, body); }
};
} // namespace service::command
