#pragma once

#include <string>
#include <string_view>
#include <vector>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/alert/alert.types.h"

namespace service::alert {

class AlertService final {
  public:
    static ruvia::task<std::string> listRules(service::middleware::RequestContext& c, const AlertListQuery& parameters);
    static ruvia::task<void> createRule(service::middleware::RequestContext& c, const RuleInput& input);
    static ruvia::task<void> updateRule(service::middleware::RequestContext& c, std::string_view id, const RuleInput& input);
    static ruvia::task<void> removeRule(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> batchRemoveRules(service::middleware::RequestContext& c, const std::vector<std::string>& ids);
    static ruvia::task<std::string> listTemplates(service::middleware::RequestContext& c, const AlertListQuery& parameters);
    static ruvia::task<std::string> templateDetail(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> createTemplate(service::middleware::RequestContext& c, const TemplateInput& input);
    static ruvia::task<void> updateTemplate(service::middleware::RequestContext& c, std::string_view id, const TemplateInput& input);
    static ruvia::task<void> removeTemplate(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<std::string> applyTemplate(service::middleware::RequestContext& c, const ApplyTemplateInput& input);
    static ruvia::task<AlertRecordPage> recordPage(service::middleware::RequestContext& c, const AlertListQuery& parameters);
    static ruvia::task<std::vector<AlertRecordRow>> recordRows(
        service::middleware::RequestContext& c,
        const AlertListQuery& parameters,
        const std::vector<std::string>& recordIds,
        const std::vector<std::string>& ruleIds,
        const std::vector<std::string>& deviceIds,
        const std::vector<std::string>& visibleIds
    );
    static ruvia::task<void> acknowledge(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> batchAcknowledge(service::middleware::RequestContext& c, const std::vector<std::string>& ids);
    static ruvia::task<std::string> stats(service::middleware::RequestContext& c);
};

} // namespace service::alert
