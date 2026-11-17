#pragma once

#include <controller.h>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "service/common/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/live.h"
#include "service/middleware/permission.h"
#include "service/middleware/validation.h"
#include "service/modules/protocol/protocol.service.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

class ProtocolController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/protocol/configs", service::middleware::AuthMiddleware)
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
        const auto models = ProtocolService::externalIoModels();
        co_return c.json(service::common::ok<ExternalIoModelsResponse>(c, models));
    }

    static std::string id(ruvia::context& c) {
        return std::string(c.req().validated<ProtocolIdParams>().get<"id">().view());
    }

    ruvia::task<ruvia::http_response> list(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& query = c.req().validated<ProtocolListQuery>();
        const auto& protocolValue = query.get<"protocol">();
        const auto protocol = protocolValue ? std::optional<std::string>(protocolValue->view()) : std::nullopt;
        const auto data = co_await ProtocolService::instance().list(request, static_cast<std::int64_t>(*query.get<"page">()), static_cast<std::int64_t>(*query.get<"pageSize">()), protocol);
        const auto payload = service::middleware::dataJson(data);
        const ruvia::http_header_view responseHeaders54[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders54 });
    }

    ruvia::task<ruvia::http_response> options(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto& query = c.req().validated<ProtocolListQuery>();
        const auto& protocol = query.get<"protocol">();
        if (!protocol) {
            service::common::fail(16003, "protocol 不能为空", 400);
        }
        const auto data = co_await ProtocolService::instance().options(request, std::string(protocol->view()), static_cast<std::int64_t>(*query.get<"page">()), static_cast<std::int64_t>(*query.get<"pageSize">()));
        const auto payload = service::middleware::dataJson(data);
        const ruvia::http_header_view responseHeaders66[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders66 });
    }

    ruvia::task<ruvia::http_response> detail(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto data = co_await ProtocolService::instance().detail(request, id(c));
        const auto payload = service::middleware::dataJson(data);
        const ruvia::http_header_view responseHeaders73[]{ { "Content-Type", "application/json" } };
        co_return c.body(std::string_view(payload), { .headers_ = responseHeaders73 });
    }

    ruvia::task<ruvia::http_response> testExpression(ruvia::context& c) {
        const auto result = ProtocolService::testExpression(c.req().validated<ExpressionTestBody>());
        co_return c.json(service::common::ok<ExpressionTestResponse>(c, result));
    }

    ruvia::task<ruvia::http_response> validateExpression(ruvia::context& c) {
        const auto result = ProtocolService::validateExpression(c.req().validated<ExpressionValidateBody>());
        auto response = service::common::ok<ExpressionValidateResponse>(c, result);
        response.set<"message">("校验通过");
        co_return c.json(response);
    }

    ruvia::task<ruvia::http_response> previewMqtt(ruvia::context& c) {
        const auto result = ProtocolService::previewMqtt(c.req().validated<MqttPreviewBody>());
        co_return c.json(service::common::ok<MqttPreviewResponse>(c, result));
    }

    ruvia::task<ruvia::http_response> create(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await ProtocolService::instance().create(request, c.req().validated<CreateProtocolBody>());
        co_return c.json(service::common::operation(c, "创建成功"));
    }

    ruvia::task<ruvia::http_response> createDlt645Point(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await ProtocolService::instance().createDlt645Point(request, id(c), c.req().validated<CreateDlt645PointBody>());
        co_return c.json(service::common::operation(c, "点位已添加"));
    }

    ruvia::task<ruvia::http_response> update(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await ProtocolService::instance().update(request, id(c), c.req().validated<UpdateProtocolBody>());
        co_return c.json(service::common::operation(c, "更新成功"));
    }

    ruvia::task<ruvia::http_response> remove(ruvia::context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await ProtocolService::instance().remove(request, id(c));
        co_return c.json(service::common::operation(c, "删除成功"));
    }
};

} // namespace service::protocol
