#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/alert/alert.types.h"

namespace service::alert {

class AlertTemplateService final {
  public:
    static ruvia::task<std::string> list(service::middleware::RequestContext& c, const AlertListQuery& parameters);
    static ruvia::task<std::string> detail(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> create(service::middleware::RequestContext& c, const TemplateInput& input);
    static ruvia::task<void> update(service::middleware::RequestContext& c, std::string_view id, const TemplateInput& input);
    static ruvia::task<void> remove(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<ApplyTemplateResult> apply(service::middleware::RequestContext& c, const ApplyTemplateInput& input);
};

} // namespace service::alert
