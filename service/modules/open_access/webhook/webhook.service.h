#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/open_access/open_access.types.h"

namespace service::open_access {

class WebhookService final {
  public:
    static ruvia::task<std::string> list(service::middleware::RequestContext& c, const WebhookQueryParams& filters);
    static ruvia::task<CreatedWebhook> create(service::middleware::RequestContext& c, const CreateWebhookBody& payload);
    static ruvia::task<void> update(service::middleware::RequestContext& c, std::string_view id, const UpdateWebhookBody& payload);
    static ruvia::task<void> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::open_access
