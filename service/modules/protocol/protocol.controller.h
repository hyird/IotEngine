#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
#include "service/common/worker/port.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/middleware/request_context.h"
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
    ruvia::task<ruvia::http_response> externalIoModels(ruvia::buffered_context& c) {
        static const ruvia::shared_bytes body = [] {
            return ruvia::shared_bytes(std::make_shared<const std::string>(ruvia::to_json(service::common::ok<ExternalIoModelsResponse>(ProtocolExternalIoService::externalIoModels()))));
        }();
        co_return service::common::sharedJsonResponse(c, body);
    }

    ruvia::task<ruvia::http_response> list(ruvia::buffered_context& c, const ProtocolListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& protocolValue = query.get<"protocol">();
        const auto protocol = protocolValue ? std::optional<std::string_view>(protocolValue->view()) : std::nullopt;
        co_return common::respondData(c, co_await ProtocolQueryService::list(request, query.get<"page">(), query.get<"pageSize">(), protocol));
    }

    ruvia::task<ruvia::http_response> options(ruvia::buffered_context& c, const ProtocolListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& protocol = query.get<"protocol">();
        if (!protocol) {
            co_return service::common::errorResponse(c, service::common::DomainError::of(16003, "protocol 不能为空", 400));
        }
        co_return common::respondData(c, co_await ProtocolQueryService::options(request, protocol->view(), query.get<"page">(), query.get<"pageSize">()));
    }

    ruvia::task<ruvia::http_response> detail(ruvia::buffered_context& c, const ProtocolIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return common::respondData(c, co_await ProtocolQueryService::detail(request, params.get<"id">().view()));
    }

    ruvia::task<ruvia::http_response> testExpression(ruvia::buffered_context& c, const ExpressionTestBody& body) {
        co_return service::common::respondOk<ExpressionTestResponse>(c, ProtocolExpressionService::testExpression(body));
    }

    ruvia::task<ruvia::http_response> validateExpression(ruvia::buffered_context& c, const ExpressionValidateBody& body) {
        auto validated = ProtocolExpressionService::validateExpression(body);
        if (!validated) {
            co_return service::common::errorResponse(c, validated.error());
        }
        auto response = service::common::ok<ExpressionValidateResponse>(std::move(*validated));
        response.set<"message">("校验通过");
        co_return c.json(response);
    }

    ruvia::task<ruvia::http_response> previewMqtt(ruvia::buffered_context& c, const MqttPreviewBody& body) {
        const auto mqtt = common::tryPort<common::MqttReportPort>(c, "MQTT report port is not registered");
        if (!mqtt) {
            co_return service::common::errorResponse(c, mqtt.error());
        }
        const auto derived = common::tryPort<common::DerivedPointPort>(c, "Derived point port is not registered");
        if (!derived) {
            co_return service::common::errorResponse(c, derived.error());
        }
        co_return service::common::respondOk<MqttPreviewResponse>(c, MqttPreviewService::previewMqtt(**mqtt, **derived, body));
    }

    ruvia::task<ruvia::http_response> create(ruvia::buffered_context& c, const CreateProtocolBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await ProtocolConfigService::create(request, body), "创建成功");
    }

    ruvia::task<ruvia::http_response> createDlt645Point(ruvia::buffered_context& c, const ProtocolIdParams& params, const CreateDlt645PointBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await ProtocolPointService::createDlt645Point(request, params.get<"id">().view(), body), "点位已添加");
    }

    ruvia::task<ruvia::http_response> update(ruvia::buffered_context& c, const ProtocolIdParams& params, const UpdateProtocolBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await ProtocolConfigService::update(request, params.get<"id">().view(), body), "更新成功");
    }

    ruvia::task<ruvia::http_response> remove(ruvia::buffered_context& c, const ProtocolIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await ProtocolConfigService::remove(request, params.get<"id">().view()), "删除成功");
    }
};

} // namespace service::protocol
