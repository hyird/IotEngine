#pragma once

#include <optional>
#include <utility>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
#include "service/middleware/permission.h"
#include "service/middleware/request_context.h"
#include "service/middleware/validation.h"
#include "service/modules/open_access/authorization/authorization.service.h"
#include "service/modules/open_access/external/command.service.h"
#include "service/modules/open_access/key/key.service.h"
#include "service/modules/open_access/live/live.query.h"
#include "service/modules/open_access/log/log.service.h"
#include "service/modules/open_access/mqtt/mqtt.service.h"
#include "service/modules/open_access/open_access.types.h"
#include "service/modules/open_access/webhook/webhook.service.h"

namespace service::open_access {

class AccessAdminController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/open-access", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(AccessAdminController)
    RUVIA_GET("/devices/options", devices, service::middleware::PermissionMiddleware<"iot:open-access:query">);
    RUVIA_GET("/keys", keys, service::middleware::PermissionMiddleware<"iot:open-access:query">);
    RUVIA_GET("/webhooks", webhooks, service::middleware::PermissionMiddleware<"iot:open-access:query">, ruvia::query_model<WebhookQueryParams>);
    RUVIA_GET("/logs", logs, service::middleware::PermissionMiddleware<"iot:open-access:query">, ruvia::query_model<AccessLogParams>);
    RUVIA_POST("/keys", createKey, service::middleware::PermissionMiddleware<"iot:open-access:add">, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<CreateAccessKeyBody>);
    RUVIA_PUT("/keys/:id", updateKey, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<UpdateAccessKeyBody>);
    RUVIA_POST("/keys/:id/rotate", rotateKey, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>);
    RUVIA_DELETE("/keys/:id", removeKey, service::middleware::PermissionMiddleware<"iot:open-access:delete">, ruvia::path_model<AccessIdParams>);
    RUVIA_POST("/webhooks", createWebhook, service::middleware::PermissionMiddleware<"iot:open-access:add">, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<CreateWebhookBody>);
    RUVIA_PUT("/webhooks/:id", updateWebhook, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<UpdateWebhookBody>);
    RUVIA_DELETE("/webhooks/:id", removeWebhook, service::middleware::PermissionMiddleware<"iot:open-access:delete">, ruvia::path_model<AccessIdParams>);
    RUVIA_GET("/mqtt-configs", mqtt, service::middleware::PermissionMiddleware<"iot:open-access:query">, ruvia::query_model<WebhookQueryParams>);
    RUVIA_POST("/mqtt-configs", createMqtt, service::middleware::PermissionMiddleware<"iot:open-access:add">, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<MqttSaveBody>);
    RUVIA_PUT("/mqtt-configs/:id", updateMqtt, service::middleware::PermissionMiddleware<"iot:open-access:edit">, ruvia::path_model<AccessIdParams>, service::middleware::ValidationErrorCodeMiddleware<19002>, ruvia::json_body<MqttSaveBody>);
    RUVIA_DELETE("/mqtt-configs/:id", removeMqtt, service::middleware::PermissionMiddleware<"iot:open-access:delete">, ruvia::path_model<AccessIdParams>);
    RUVIA_ROUTES_END
  private:
    ruvia::task<ruvia::http_response> devices(ruvia::buffered_context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondJsonDocument(c, co_await AccessKeyService::deviceOptions(request));
    }

    ruvia::task<ruvia::http_response> keys(ruvia::buffered_context& c) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondJsonDocument(c, co_await AccessKeyService::list(request));
    }

    ruvia::task<ruvia::http_response> webhooks(ruvia::buffered_context& c, const WebhookQueryParams& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondJsonDocument(c, co_await WebhookService::list(request, query));
    }

    ruvia::task<ruvia::http_response> logs(ruvia::buffered_context& c, const AccessLogParams& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondJsonDocument(c, co_await AccessLogService::list(request, query));
    }

    ruvia::task<ruvia::http_response> createKey(ruvia::buffered_context& c, const CreateAccessKeyBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondData(c, co_await AccessKeyService::create(request, body));
    }

    ruvia::task<ruvia::http_response> updateKey(ruvia::buffered_context& c, const AccessIdParams& params, const UpdateAccessKeyBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AccessKeyService::update(request, params.get<"id">().view(), body), "操作成功");
    }

    ruvia::task<ruvia::http_response> rotateKey(ruvia::buffered_context& c, const AccessIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondData(c, co_await AccessKeyService::rotate(request, params.get<"id">().view()));
    }

    ruvia::task<ruvia::http_response> removeKey(ruvia::buffered_context& c, const AccessIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AccessKeyService::remove(request, params.get<"id">().view()), "操作成功");
    }

    ruvia::task<ruvia::http_response> createWebhook(ruvia::buffered_context& c, const CreateWebhookBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondData(c, co_await WebhookService::create(request, body));
    }

    ruvia::task<ruvia::http_response> updateWebhook(ruvia::buffered_context& c, const AccessIdParams& params, const UpdateWebhookBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await WebhookService::update(request, params.get<"id">().view(), body), "操作成功");
    }

    ruvia::task<ruvia::http_response> mqtt(ruvia::buffered_context& c, const WebhookQueryParams& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondData(c, co_await MqttService::list(request, query));
    }

    ruvia::task<ruvia::http_response> createMqtt(ruvia::buffered_context& c, const MqttSaveBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await MqttService::save(request, std::nullopt, body), "MQTT 配置已创建");
    }

    ruvia::task<ruvia::http_response> updateMqtt(ruvia::buffered_context& c, const AccessIdParams& params, const MqttSaveBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await MqttService::save(request, params.get<"id">().view(), body), "MQTT 配置已更新");
    }

    ruvia::task<ruvia::http_response> removeMqtt(ruvia::buffered_context& c, const AccessIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await MqttService::remove(request, params.get<"id">().view()), "MQTT 配置已删除");
    }

    ruvia::task<ruvia::http_response> removeWebhook(ruvia::buffered_context& c, const AccessIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await WebhookService::remove(request, params.get<"id">().view()), "操作成功");
    }
};

class AccessController final {
  public:
    RUVIA_CONTROLLER_GROUP("/open-api/device")
    RUVIA_ROUTES_BEGIN(AccessController)
    RUVIA_GET("/list", devices);
    RUVIA_GET("/realtime", realtime);
    RUVIA_GET("/history", history);
    RUVIA_POST("/command", command);
    RUVIA_GET("/alert", alerts);
    RUVIA_ROUTES_END

  private:
    ruvia::task<void> devices(ruvia::stream_context& c) {
        return AccessLiveQuery::serve(c, AccessLiveQuery::View::Devices);
    }

    ruvia::task<void> realtime(ruvia::stream_context& c) {
        return AccessLiveQuery::serve(c, AccessLiveQuery::View::Realtime);
    }

    ruvia::task<void> history(ruvia::stream_context& c) {
        return AccessLiveQuery::serve(c, AccessLiveQuery::View::History);
    }

    ruvia::task<void> alerts(ruvia::stream_context& c) {
        return AccessLiveQuery::serve(c, AccessLiveQuery::View::Alerts);
    }

    ruvia::task<ruvia::http_response> command(ruvia::buffered_context& c) {
        service::middleware::RequestContext request(c, {});
        const auto session = co_await AccessAuthorizationService::authenticate(request, kScopeCommand);
        if (!session) {
            co_return service::common::errorResponse(c, session.error());
        }
        const auto parsedBody = co_await c.read_json<service::command::DeviceCommandBody>();
        if (!parsedBody) {
            co_return c.error_response(parsedBody.error().view());
        }
        co_return service::common::respondOk<service::command::DeviceCommandCreateResponse>(
            c,
            co_await ExternalCommandService::create(request, *session, *parsedBody)
        );
    }
};

} // namespace service::open_access
