#pragma once

#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/middleware/request_context.h"
#include "service/modules/open_access/open_access.types.h"

namespace service::open_access {

class AccessKeyService final {
  public:
    struct Credential final {
        std::string key;
        std::string prefix;
        std::string hash;
    };

    [[nodiscard]] static Credential issue();
    static ruvia::task<std::string> list(service::middleware::RequestContext& c);
    static ruvia::task<std::string> deviceOptions(service::middleware::RequestContext& c);
    static ruvia::task<CreatedAccessKey> create(service::middleware::RequestContext& c, const CreateAccessKeyBody& payload);
    static ruvia::task<void> update(service::middleware::RequestContext& c, std::string_view id, const UpdateAccessKeyBody& payload);
    static ruvia::task<RotatedAccessKey> rotate(service::middleware::RequestContext& c, std::string_view id);
    static ruvia::task<void> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::open_access
