#include "service/modules/open_access/authorization/authorization.service.h"

#include <optional>
#include <string>
#include <utility>

#include <ruvia/redis_executor.h>

#include "service/common/access/access.message.h"
#include "service/common/http/http.h"
#include "service/common/messaging/envelope.h"
#include "service/infra/redis/commands.h"
#include "service/modules/open_access/open_access.entity.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/utils/crypto.h"
#include "service/utils/text.h"

namespace service::open_access {

namespace {

ruvia::task<std::optional<service::message::access::session::Entry>> loadSession(
    service::middleware::RequestContext& c,
    std::string_view rawKey
) {
    static const ruvia::redis_script script{ entities::kLoadSessionScript };
    const auto keyHash = service::utils::sha256Hex(rawKey);
    const std::string_view keys[]{ service::message::access::session::kActiveVersionKey };
    const std::string_view args[]{ keyHash, service::message::access::session::kVersionPrefix };
    const auto reply = co_await redis(c).eval_script(script, keys, args);
    if (reply.kind() == ruvia::redis_value::kind_type::null) {
        co_return std::nullopt;
    }
    if (!reply.is_string()) {
        service::infra::redis::throwReplyError("load projected access session", reply);
    }
    co_return service::message::access::session::decode(reply.string());
}

} // namespace

ruvia::task<service::common::Result<AccessSession>> AccessAuthorizationService::authenticate(
    service::middleware::RequestContext& c,
    std::string_view requiredScope
) {
    const auto key = c.connection().request().unique_header("X-Access-Key");
    if (key.status_ == ruvia::unique_lookup_status::repeated) {
        co_return service::common::err(kUnauthorizedErrorCode, "X-Access-Key 不能重复", 401);
    }
    const auto raw = service::utils::trim(key.value_);
    if (raw.empty()) {
        co_return service::common::err(kUnauthorizedErrorCode, "缺少 X-Access-Key", 401);
    }
    auto projected = co_await loadSession(c, raw);
    if (!projected) {
        co_return service::common::err(kUnauthorizedErrorCode, "AccessKey 无效", 401);
    }
    if (projected->status != "enabled") {
        co_return service::common::err(kForbiddenErrorCode, "AccessKey 已被禁用", 403);
    }
    if (service::message::access::session::expired(*projected, service::message::utcNowMilliseconds())) {
        co_return service::common::err(kUnauthorizedErrorCode, "AccessKey 已过期", 401);
    }
    AccessSession session;
    session.id = std::move(projected->id);
    session.deviceIds = std::move(projected->deviceIds);
    session.expiresAtMs = projected->expiresAtMs;
    if (!requiredScope.empty() && !projected->scopes.contains(requiredScope)) {
        co_return service::common::err(kForbiddenErrorCode, "AccessKey 未开通所需权限", 403);
    }
    co_return session;
}

} // namespace service::open_access
