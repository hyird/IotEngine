#pragma once

#include <string>
#include <string_view>
#include <vector>

#include <ruvia/model_scalars.h>
#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/alert/alert.types.h"

namespace service::alert {

struct AlertRecordChanges final {
    std::vector<ruvia::uuid> records;
    std::vector<ruvia::uuid> rules;
    std::vector<ruvia::uuid> devices;
};

class AlertRecordService final {
  public:
    static ruvia::task<std::string> page(service::middleware::RequestContext& c, const AlertListQuery& parameters);
    static ruvia::task<std::vector<AlertRecordRow>> rows(service::middleware::RequestContext& c, const AlertListQuery& parameters, const AlertRecordChanges& changes, const std::vector<ruvia::uuid>& visibleIds);
    static ruvia::task<void> acknowledge(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> batchAcknowledge(service::middleware::RequestContext& c, const AlertBatchBody& body);
    static ruvia::task<std::string> stats(service::middleware::RequestContext& c);
};

} // namespace service::alert
