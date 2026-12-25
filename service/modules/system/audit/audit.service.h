#pragma once

#include <optional>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/types/uuid.h"
#include "service/entities/audit.entity.h"
#include "service/infra/worker/uuid_v7.h"

namespace service::audit {

template <typename Database>
ruvia::task<void> recordSuccess(Database&& database, common::UuidV7State& state, std::string_view actor, std::string_view action, std::string_view resource, std::string_view id, std::optional<std::string_view> details = std::nullopt) {
    service::entities::SecurityAuditLogEntity event;
    event.set<"id">(infra::nextUuidV7(state));
    event.set<"actor_user_id">(actor);
    event.set<"action">(action);
    event.set<"resource_type">(resource);
    if (!id.empty()) {
        event.set<"resource_id">(id);
    }
    event.set<"outcome">("success");
    if (details) {
        event.set<"details">(*details);
    }
    (void)co_await database.template repository<service::entities::SecurityAuditLogEntity>().insert(event);
}

} // namespace service::audit
