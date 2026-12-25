#pragma once

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/live/live.stream.h"
#include "service/middleware/permission.h"
#include "service/middleware/request_context.h"
#include "service/middleware/validation.h"
#include "service/modules/alert/alert.error.h"
#include "service/modules/alert/alert.types.h"
#include "service/modules/alert/live/live.query.h"
#include "service/modules/alert/record/record.service.h"
#include "service/modules/alert/rule/rule.service.h"
#include "service/modules/alert/template/template.service.h"

namespace service::alert {
class AlertController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/alerts", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(AlertController)
    RUVIA_GET("/rules", rules, service::middleware::PermissionMiddleware<"iot:alert:query">, ruvia::query_model<AlertListQuery>);
    RUVIA_GET("/templates", templates, service::middleware::PermissionMiddleware<"iot:alert:query">, ruvia::query_model<AlertListQuery>);
    RUVIA_GET("/events", alertEvents, service::middleware::PermissionMiddleware<"iot:alert:query">, ruvia::query_model<AlertListQuery>);
    RUVIA_GET("/templates/:id", templateDetail, service::middleware::PermissionMiddleware<"iot:alert:query">, ruvia::path_model<AlertIdParams>);
    RUVIA_POST("/rules", createRule, service::middleware::PermissionMiddleware<"iot:alert:add">, service::middleware::ValidationErrorCodeMiddleware<kInvalidRequestErrorCode>, ruvia::json_body<RuleInput>);
    RUVIA_DELETE("/rules", batchRemoveRules, service::middleware::PermissionMiddleware<"iot:alert:delete">, service::middleware::ValidationErrorCodeMiddleware<kInvalidRequestErrorCode>, ruvia::json_body<AlertBatchBody>);
    RUVIA_POST("/rules/apply-template", applyTemplate, service::middleware::PermissionMiddleware<"iot:alert:add">, service::middleware::ValidationErrorCodeMiddleware<kInvalidRequestErrorCode>, ruvia::json_body<ApplyTemplateInput>);
    RUVIA_POST("/templates", createTemplate, service::middleware::PermissionMiddleware<"iot:alert:add">, service::middleware::ValidationErrorCodeMiddleware<kInvalidRequestErrorCode>, ruvia::json_body<TemplateInput>);
    RUVIA_POST("/records/batch-ack", batchAcknowledge, service::middleware::PermissionMiddleware<"iot:alert:ack">, service::middleware::ValidationErrorCodeMiddleware<kInvalidRequestErrorCode>, ruvia::json_body<AlertBatchBody>);
    RUVIA_PUT("/rules/:id", updateRule, service::middleware::PermissionMiddleware<"iot:alert:edit">, ruvia::path_model<AlertIdParams>, service::middleware::ValidationErrorCodeMiddleware<kInvalidRequestErrorCode>, ruvia::json_body<RuleInput>);
    RUVIA_DELETE("/rules/:id", removeRule, service::middleware::PermissionMiddleware<"iot:alert:delete">, ruvia::path_model<AlertIdParams>);
    RUVIA_PUT("/templates/:id", updateTemplate, service::middleware::PermissionMiddleware<"iot:alert:edit">, ruvia::path_model<AlertIdParams>, service::middleware::ValidationErrorCodeMiddleware<kInvalidRequestErrorCode>, ruvia::json_body<TemplateInput>);
    RUVIA_DELETE("/templates/:id", removeTemplate, service::middleware::PermissionMiddleware<"iot:alert:delete">, ruvia::path_model<AlertIdParams>);
    RUVIA_POST("/records/:id/ack", acknowledge, service::middleware::PermissionMiddleware<"iot:alert:ack">, ruvia::path_model<AlertIdParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> rules(ruvia::buffered_context& c, const AlertListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondJsonDocument(c, co_await AlertRuleService::list(request, query));
    }

    ruvia::task<ruvia::http_response> templates(ruvia::buffered_context& c, const AlertListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondJsonDocument(c, co_await AlertTemplateService::list(request, query));
    }

    ruvia::task<ruvia::http_response> templateDetail(ruvia::buffered_context& c, const AlertIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondJsonDocument(c, co_await AlertTemplateService::detail(request, params.get<"id">().view()));
    }

    ruvia::task<void> alertEvents(ruvia::stream_context& c, const AlertListQuery& query) {
        auto stream = service::middleware::EventStreamRequest::negotiate(c);
        if (!stream) {
            c.respond(service::common::errorResponse(c, stream.error()));
            co_return;
        }
        AlertLiveQuery live(query);
        co_await service::middleware::serveLive(*stream, service::middleware::requireAuth(c).userId, live.channels());
    }

    ruvia::task<ruvia::http_response> createRule(ruvia::buffered_context& c, const RuleInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AlertRuleService::create(request, body), "操作成功");
    }

    ruvia::task<ruvia::http_response> updateRule(ruvia::buffered_context& c, const AlertIdParams& params, const RuleInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AlertRuleService::update(request, params.get<"id">().view(), body), "操作成功");
    }

    ruvia::task<ruvia::http_response> removeRule(ruvia::buffered_context& c, const AlertIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AlertRuleService::remove(request, params.get<"id">().view()), "操作成功");
    }

    ruvia::task<ruvia::http_response> batchRemoveRules(ruvia::buffered_context& c, const AlertBatchBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AlertRuleService::batchRemove(request, body), "操作成功");
    }

    ruvia::task<ruvia::http_response> applyTemplate(ruvia::buffered_context& c, const ApplyTemplateInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondData(c, co_await AlertTemplateService::apply(request, body));
    }

    ruvia::task<ruvia::http_response> createTemplate(ruvia::buffered_context& c, const TemplateInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AlertTemplateService::create(request, body), "操作成功");
    }

    ruvia::task<ruvia::http_response> updateTemplate(ruvia::buffered_context& c, const AlertIdParams& params, const TemplateInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AlertTemplateService::update(request, params.get<"id">().view(), body), "操作成功");
    }

    ruvia::task<ruvia::http_response> removeTemplate(ruvia::buffered_context& c, const AlertIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AlertTemplateService::remove(request, params.get<"id">().view()), "操作成功");
    }

    ruvia::task<ruvia::http_response> acknowledge(ruvia::buffered_context& c, const AlertIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AlertRecordService::acknowledge(request, params.get<"id">().view()), "操作成功");
    }

    ruvia::task<ruvia::http_response> batchAcknowledge(ruvia::buffered_context& c, const AlertBatchBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await AlertRecordService::batchAcknowledge(request, body), "操作成功");
    }
};
} // namespace service::alert
