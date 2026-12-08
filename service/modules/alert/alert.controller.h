#pragma once
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>

#include "service/common/http.h"
#include "service/common/message_live.h"
#include "service/middleware/auth.h"
#include "service/middleware/live.h"
#include "service/middleware/permission.h"
#include "service/middleware/validation.h"
#include "service/modules/alert/alert.service.h"
#include "service/modules/alert/alert.types.h"

namespace service::alert {
class AlertController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/alerts", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(AlertController)
    RUVIA_GET("/rules", rules, service::middleware::PermissionMiddleware<"iot:alert:query">, ruvia::query_model<AlertListQuery>);
    RUVIA_GET("/templates", templates, service::middleware::PermissionMiddleware<"iot:alert:query">, ruvia::query_model<AlertListQuery>);
    RUVIA_GET("/events", alertEvents, service::middleware::PermissionMiddleware<"iot:alert:query">, ruvia::query_model<AlertListQuery>);
    RUVIA_GET("/templates/:id", templateDetail, service::middleware::PermissionMiddleware<"iot:alert:query">, ruvia::path_model<AlertIdParams>);
    RUVIA_POST("/rules", createRule, service::middleware::PermissionMiddleware<"iot:alert:add">, service::middleware::ValidationErrorCodeMiddleware<20001>, ruvia::json_body<RuleInput>);
    RUVIA_DELETE("/rules", batchRemoveRules, service::middleware::PermissionMiddleware<"iot:alert:delete">, service::middleware::ValidationErrorCodeMiddleware<20001>, ruvia::json_body<AlertBatchBody>);
    RUVIA_POST("/rules/apply-template", applyTemplate, service::middleware::PermissionMiddleware<"iot:alert:add">, service::middleware::ValidationErrorCodeMiddleware<20001>, ruvia::json_body<ApplyTemplateInput>);
    RUVIA_POST("/templates", createTemplate, service::middleware::PermissionMiddleware<"iot:alert:add">, service::middleware::ValidationErrorCodeMiddleware<20001>, ruvia::json_body<TemplateInput>);
    RUVIA_POST("/records/batch-ack", batchAcknowledge, service::middleware::PermissionMiddleware<"iot:alert:ack">, service::middleware::ValidationErrorCodeMiddleware<20001>, ruvia::json_body<AlertBatchBody>);
    RUVIA_PUT("/rules/:id", updateRule, service::middleware::PermissionMiddleware<"iot:alert:edit">, ruvia::path_model<AlertIdParams>, service::middleware::ValidationErrorCodeMiddleware<20001>, ruvia::json_body<RuleInput>);
    RUVIA_DELETE("/rules/:id", removeRule, service::middleware::PermissionMiddleware<"iot:alert:delete">, ruvia::path_model<AlertIdParams>);
    RUVIA_PUT("/templates/:id", updateTemplate, service::middleware::PermissionMiddleware<"iot:alert:edit">, ruvia::path_model<AlertIdParams>, service::middleware::ValidationErrorCodeMiddleware<20001>, ruvia::json_body<TemplateInput>);
    RUVIA_DELETE("/templates/:id", removeTemplate, service::middleware::PermissionMiddleware<"iot:alert:delete">, ruvia::path_model<AlertIdParams>);
    RUVIA_POST("/records/:id/ack", acknowledge, service::middleware::PermissionMiddleware<"iot:alert:ack">, ruvia::path_model<AlertIdParams>);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> rules(ruvia::context& c, const AlertListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AlertService::instance().listRules(request, query)));
    }

    ruvia::task<ruvia::http_response> templates(ruvia::context& c, const AlertListQuery& query) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AlertService::instance().listTemplates(request, query)));
    }

    ruvia::task<ruvia::http_response> templateDetail(ruvia::context& c, const AlertIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AlertService::instance().templateDetail(request, params.get<"id">().view())));
    }

    ruvia::task<void> alertEvents(ruvia::context& c, const AlertListQuery& query) {
        namespace topic = service::message::live::topic;

        // 分页记录：成员关系由 LiveCollection 判定；visible 保存本页记录，用于把规则、设备变化映射到本页行。
        struct RecordsState {
            service::middleware::LiveCollection collection{ true };
            std::vector<std::string> visible;
        };

        auto records = std::make_shared<RecordsState>();
        auto recordsSnapshot = [&query, records](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
            co_await service::middleware::requirePermission(request, "iot:alert:query");
            auto page = co_await AlertService::instance().recordPage(request, query);
            std::vector<service::middleware::LiveCollection::Row> rows;
            records->visible.clear();
            for (auto& row : page.rows) {
                records->visible.push_back(row.id);
                rows.push_back({ std::move(row.id), std::move(row.json) });
            }
            records->collection.assign(rows);
            co_return service::middleware::dataJson(page.json);
        };
        auto recordsUpdate = [&query, records, recordsSnapshot](service::middleware::RequestContext& request, const service::message::live::ChangeSet& changes) -> ruvia::task<std::optional<std::string>> {
            co_await service::middleware::requirePermission(request, "iot:alert:query");
            std::vector<std::string> recordIds;
            std::vector<std::string> ruleIds;
            std::vector<std::string> deviceIds;
            for (const auto& [name, ids] : changes.topics) {
                if (!ids) {
                    co_return co_await recordsSnapshot(request);
                }
                auto& target = name == topic::kAlert ? recordIds : name == topic::kAlertRule ? ruleIds
                                                                                             : deviceIds;
                target.insert(target.end(), ids->begin(), ids->end());
            }
            auto rows = co_await AlertService::instance().recordRows(request, query, recordIds, ruleIds, deviceIds, records->visible);
            service::message::live::ChangeSet::Ids requested(recordIds.begin(), recordIds.end());
            std::vector<service::middleware::LiveCollection::Row> changed;
            changed.reserve(rows.size());
            for (auto& row : rows) {
                requested.insert(row.id);
                changed.push_back({ std::move(row.id), std::move(row.json) });
            }
            auto answer = records->collection.answer(requested, changed);
            if (answer.outcome == service::middleware::LiveCollection::Outcome::Snapshot) {
                co_return co_await recordsSnapshot(request);
            }
            if (answer.outcome == service::middleware::LiveCollection::Outcome::Unchanged) {
                co_return std::nullopt;
            }
            co_return std::move(answer.payload);
        };
        std::vector<service::middleware::LiveChannel> channels;
        // 记录行显示规则名与设备名，规则、设备与分组授权变化会刷新受影响记录与统计。
        channels.push_back({ "records", { std::string(topic::kAlert), std::string(topic::kAlertRule), std::string(topic::kDevice), std::string(topic::kDeviceGroup) }, recordsSnapshot, recordsUpdate });
        channels.push_back({ "stats", { std::string(topic::kAlert), std::string(topic::kDevice), std::string(topic::kDeviceGroup) }, [](service::middleware::RequestContext& request) -> ruvia::task<std::string> {
                                co_await service::middleware::requirePermission(request, "iot:alert:query");
                                co_return service::middleware::dataJson(co_await AlertService::instance().stats(request));
                            },
                             {} });
        co_await service::middleware::serveLive(service::middleware::EventStreamRequest{ c }, service::middleware::requireAuth(c).userId, std::move(channels), [&c] {
            (void)service::middleware::requireAuth(c);
        });
    }

    ruvia::task<ruvia::http_response> createRule(ruvia::context& c, const RuleInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AlertService::instance().createRule(request, body);
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> updateRule(ruvia::context& c, const AlertIdParams& params, const RuleInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AlertService::instance().updateRule(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> removeRule(ruvia::context& c, const AlertIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AlertService::instance().removeRule(request, params.get<"id">().view());
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> batchRemoveRules(ruvia::context& c, const AlertBatchBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AlertService::instance().batchRemoveRules(request, uniqueAlertIds(body.get<"ids">()));
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> applyTemplate(ruvia::context& c, const ApplyTemplateInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return c.json_raw(service::middleware::dataJson(co_await AlertService::instance().applyTemplate(request, body)));
    }

    ruvia::task<ruvia::http_response> createTemplate(ruvia::context& c, const TemplateInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AlertService::instance().createTemplate(request, body);
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> updateTemplate(ruvia::context& c, const AlertIdParams& params, const TemplateInput& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AlertService::instance().updateTemplate(request, params.get<"id">().view(), body);
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> removeTemplate(ruvia::context& c, const AlertIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AlertService::instance().removeTemplate(request, params.get<"id">().view());
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> acknowledge(ruvia::context& c, const AlertIdParams& params) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AlertService::instance().acknowledge(request, params.get<"id">().view());
        co_return c.json(service::common::operation("操作成功"));
    }

    ruvia::task<ruvia::http_response> batchAcknowledge(ruvia::context& c, const AlertBatchBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_await AlertService::instance().batchAcknowledge(request, uniqueAlertIds(body.get<"ids">()));
        co_return c.json(service::common::operation("操作成功"));
    }
};
} // namespace service::alert
