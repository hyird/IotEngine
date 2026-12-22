#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/alert/alert.types.h"

namespace service::alert {

class AlertRuleService final {
  public:
    static ruvia::task<std::string> list(service::middleware::RequestContext& c, const AlertListQuery& parameters);
    static ruvia::task<void> create(service::middleware::RequestContext& c, const RuleInput& input);
    static ruvia::task<void> update(service::middleware::RequestContext& c, std::string_view id, const RuleInput& input);
    static ruvia::task<void> remove(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> batchRemove(service::middleware::RequestContext& c, const AlertBatchBody& body);
};

} // namespace service::alert
