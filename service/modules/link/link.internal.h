#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/modules/link/link.error.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::link {

service::common::Result<std::string> required(const std::optional<ruvia::model_string>& value, std::string_view message);

template <typename Database>
ruvia::task<service::common::Result<void>> requireLinkAccess(Database& database, std::string_view userId, std::string_view linkId, std::string_view ownerId, std::string_view requiredAction, std::string_view edgeNodeId = {}) {
    if (userId == ownerId) {
        co_return service::common::Result<void>{};
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(database, userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    if (actor->superadmin) {
        co_return service::common::Result<void>{};
    }
    if (co_await service::auth::ResourceAcl::hasAccess(database, *actor, "link", linkId, requiredAction)) {
        co_return service::common::Result<void>{};
    }
    if (!edgeNodeId.empty() && co_await service::auth::ResourceAcl::hasAccess(database, *actor, "edge_node", edgeNodeId, requiredAction)) {
        co_return service::common::Result<void>{};
    }
    co_return service::common::err(kAccessDeniedErrorCode, "没有链路操作权限", 403);
}

} // namespace service::link
