#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
#include "service/common/worker/port.h"
#include "service/middleware/auth.h"
#include "service/middleware/live/live.channel.h"
#include "service/middleware/permission.h"
#include "service/middleware/validation.h"
#include "service/modules/protocol/config/config.service.h"
#include "service/modules/protocol/expression/expression.service.h"
#include "service/modules/protocol/external_io/external_io.service.h"
#include "service/modules/protocol/mqtt/preview.service.h"
#include "service/modules/protocol/point/point.service.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/protocol/query/query.service.h"

namespace service::protocol {

class ProtocolController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/protocols", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(ProtocolController)
    RUVIA_GET("/", list, service::middleware::PermissionMiddleware<"iot:protocol:query">, ruvia::query_model<ProtocolListQuery>);
    RUVIA_GET("/options", options, service::middleware::PermissionMiddleware<"iot:protocol:query">, ruvia::query_model<ProtocolListQuery>);
    RUVIA_GET("/external-io-models", externalIoModels, service::middleware::PermissionMiddleware<"iot:protocol:query">);
    RUVIA_GET("/:id", detail, service::middleware::PermissionMiddleware<"iot:protocol:query">, ruvia::path_model<ProtocolIdParams>);
    RUVIA_POST("/", create, service::middleware::PermissionMiddleware<"iot:protocol:add">, service::middleware::ValidationErrorCodeMiddleware<16002, "enabled", 16004>, ruvia::json_body<CreateProtocolBody>);
    RUVIA_POST("/:id/points", createDlt645Point, service::middleware::PermissionMiddleware<"iot:protocol:edit">, ruvia::path_model<ProtocolIdParams>, service::middleware::ValidationErrorCodeMiddleware<16004>, ruvia::json_body<CreateDlt645PointBody>);
    RUVIA_POST("/test-expression", testExpression, service::middleware::PermissionMiddleware<"iot:protocol:query">, ruvia::json_body<ExpressionTestBody>);
    RUVIA_POST("/validate-expression", validateExpression, service::middleware::PermissionMiddleware<"iot:protocol:query">, ruvia::json_body<ExpressionValidateBody>);
    RUVIA_POST("/preview-mqtt", previewMqtt, service::middleware::PermissionMiddleware<"iot:protocol:query">, ruvia::json_body<MqttPreviewBody>);
    RUVIA_PUT("/:id", update, service::middleware::PermissionMiddleware<"iot:protocol:edit">, ruvia::path_model<ProtocolIdParams>, service::middleware::ValidationErrorCodeMiddleware<16002, "enabled", 16004>, ruvia::json_body<UpdateProtocolBody>);
    RUVIA_DELETE("/:id", remove, service::middleware::PermissionMiddleware<"iot:protocol:delete">, ruvia::path_model<ProtocolIdParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> externalIoModels(ruvia::context& c) {
        co_return c.json(service::common::ok<ExternalIoModelsResponse>(ProtocolExternalIoService::externalIoModels()));
    }

    ruvia::task<ruvia::http_response> list(ruvia::context& c, const ProtocolListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& protocolValue = query.get<"protocol">();
        const auto protocol = protocolValue ? std::optional<std::string_view>(protocolValue->view()) : std::nullopt;
        const auto data = co_await ProtocolQueryService::list(request, query.get<"page">(), query.get<"pageSize">(), protocol);
        co_return c.json_raw(service::middleware::dataJson(data));
    }

    ruvia::task<ruvia::http_response> options(ruvia::context& c, const ProtocolListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& protocol = query.get<"protocol">();
        if (!protocol) {
            service::common::fail(16003, "protocol 不能为空", 400);
        }
        const auto data = co_await ProtocolQueryService::options(request, protocol->view(), query.get<"page">(), query.get<"pageSize">());
        co_return c.json_raw(service::middleware::dataJson(data));
    }

    ruvia::task<ruvia::http_response> detail(ruvia::context& c, const ProtocolIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto data = co_await ProtocolQueryService::detail(request, params.get<"id">().view());
        co_return c.json_raw(service::middleware::dataJson(data));
    }

    ruvia::task<ruvia::http_response> testExpression(ruvia::context& c, const ExpressionTestBody& body) {
        co_return c.json(service::common::ok<ExpressionTestResponse>(ProtocolExpressionService::testExpression(body)));
    }

    ruvia::task<ruvia::http_response> validateExpression(ruvia::context& c, const ExpressionValidateBody& body) {
        auto response = service::common::ok<ExpressionValidateResponse>(ProtocolExpressionService::validateExpression(body));
        response.set<"message">("校验通过");
        co_return c.json(response);
    }

    ruvia::task<ruvia::http_response> previewMqtt(ruvia::context& c, const MqttPreviewBody& body) {
        co_return c.json(service::common::ok<MqttPreviewResponse>(MqttPreviewService::previewMqtt(common::requirePort<common::MqttReportPort>(c, "MQTT report port is not registered"), common::requirePort<common::DerivedPointPort>(c, "Derived point port is not registered"), body)));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c, const CreateProtocolBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await ProtocolConfigService::create(request, body);
        co_return c.json(service::common::operation("创建成功"));
    }

    ruvia::task<ruvia::http_response> createDlt645Point(ruvia::context& c, const ProtocolIdParams& params, const CreateDlt645PointBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await ProtocolPointService::createDlt645Point(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("点位已添加"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c, const ProtocolIdParams& params, const UpdateProtocolBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await ProtocolConfigService::update(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("更新成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c, const ProtocolIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await ProtocolConfigService::remove(request, params.get<"id">().view());
        co_return c.json(service::common::operation("删除成功"));
    }
};

} // namespace service::protocol
