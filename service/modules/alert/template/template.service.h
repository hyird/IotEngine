#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/alert/alert.types.h"

namespace service::alert {

class AlertTemplateService final {
  public:
    static ruvia::task<service::common::Result<std::string>> list(service::middleware::RequestContext& c, const AlertListQuery& parameters);
    static ruvia::task<service::common::Result<std::string>> detail(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<service::common::Result<void>> create(service::middleware::RequestContext& c, const TemplateInput& input);
    static ruvia::task<service::common::Result<void>> update(service::middleware::RequestContext& c, std::string_view id, const TemplateInput& input);
    static ruvia::task<service::common::Result<void>> remove(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<service::common::Result<ApplyTemplateResult>> apply(service::middleware::RequestContext& c, const ApplyTemplateInput& input);
};

} // namespace service::alert
