#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/open_access/open_access.types.h"

namespace service::open_access {

class MqttService final {
  public:
    static ruvia::task<service::common::Result<ruvia::model_boxed_array<MqttItem>>> list(service::middleware::RequestContext& c, const WebhookQueryParams& filters);
    static ruvia::task<service::common::Result<void>> save(service::middleware::RequestContext& c, std::optional<std::string_view> id, const MqttSaveBody& payload);
    static ruvia::task<service::common::Result<void>> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::open_access
