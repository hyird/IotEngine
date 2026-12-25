#pragma once

#include <functional>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_query.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/entities/open_access.entity.h"
#include "service/middleware/request_context.h"

namespace service::open_access {

struct KeyState final {
    std::string name;
    std::string status;
    std::set<std::string, std::less<>> scopes;
    std::vector<std::string> deviceIds;
    std::optional<std::string> expiresAt;
    std::optional<std::string> remark;
};

class KeyAuthorization final {
  public:
    static ruvia::task<service::common::Result<service::entities::OpenAccessKeyEntity>> requireKey(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction = "write");
    static ruvia::task<service::common::Result<KeyState>> loadKey(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction = "write");
    static ruvia::task<service::common::Result<void>> ensureDevicesAccessible(service::middleware::RequestContext& c, const std::vector<std::string>& ids, bool requireOperate);
    // A missing predicate means the actor has unrestricted read access.
    static ruvia::task<service::common::Result<std::optional<ruvia::db_predicate>>> readScope(service::middleware::RequestContext& c, std::string_view keyAlias, std::optional<ruvia::db_expr> webhookId = std::nullopt);
};

} // namespace service::open_access
