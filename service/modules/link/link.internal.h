#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/modules/link/link.error.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::link {

std::string required(const std::optional<ruvia::model_string>& value, std::string_view message);

template <typename Database>
ruvia::task<void> requireLinkAccess(Database& database, std::string_view userId, std::string_view linkId, std::string_view ownerId, std::string_view requiredAction, std::string_view edgeNodeId = {}) {
    if (userId == ownerId) {
        co_return;
    }
    const auto actor = co_await service::auth::ResourceAcl::loadActor(database, userId);
    if (actor.superadmin) {
        co_return;
    }
    if (co_await service::auth::ResourceAcl::hasAccess(database, actor, "link", linkId, requiredAction)) {
        co_return;
    }
    if (!edgeNodeId.empty() && co_await service::auth::ResourceAcl::hasAccess(database, actor, "edge_node", edgeNodeId, requiredAction)) {
        co_return;
    }
    service::common::fail(kAccessDeniedErrorCode, "没有链路操作权限", 403);
}

} // namespace service::link
