#include <exception>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>

#include "service/common/access/access.message.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/infra/logging/log.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/utils/text.h"

namespace service::open_access {

std::optional<std::string> trimAccessText(const std::optional<ruvia::model_string>& value) {
    if (!value) {
        return std::nullopt;
    }
    auto text = service::utils::trim(value->view());
    return text.empty() ? std::nullopt : std::optional<std::string>(std::move(text));
}

std::set<std::string, std::less<>> accessStringSet(const ruvia::model_array<ruvia::model_string>& values) {
    std::set<std::string, std::less<>> result;
    for (const auto& value : values) {
        result.emplace(value.view());
    }
    return result;
}

std::set<std::string, std::less<>> parseStringArray(std::string_view json) {
    const auto parsed = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(json);
    if (!parsed) {
        return {};
    }
    return accessStringSet(*parsed);
}

ruvia::db_predicate activeTarget(std::string_view kind, std::string_view id) {
    using Target = entities::OpenDeliveryTargetEntity;
    return (Target::column<"id">().to_expr() == common::database::uuid(id)) &&
        (Target::column<"kind">().to_expr() == kind) && Target::column<"deleted_at">().is_null();
}

ruvia::task<void> ensureTargetNameAvailable(service::middleware::RequestContext& c, std::string_view kind, std::string_view accessKeyId, std::string_view name, std::optional<std::string_view> except) {
    using Target = entities::OpenDeliveryTargetEntity;
    auto query = db(c).repository<Target>().query_builder();
    query.where(Target::column<"access_key_id">().to_expr() == common::database::uuid(accessKeyId))
        .and_where(Target::column<"kind">().to_expr() == kind)
        .and_where(Target::column<"name">().to_expr() == name)
        .and_where(Target::column<"deleted_at">().is_null());
    if (except) {
        query.and_where(Target::column<"id">().to_expr() != common::database::uuid(*except));
    }
    if (co_await query.get_exists()) {
        common::fail(kConflictErrorCode, kind == "mqtt" ? "同一调用配置下的 MQTT 名称已存在" : "同一调用配置下的 Webhook 名称已存在", 409);
    }
}

ruvia::task<void> removeTarget(service::middleware::RequestContext& c, std::string_view kind, std::string_view id, std::string_view accessKeyId) {
    using Target = entities::OpenDeliveryTargetEntity;
    co_await db(c).in_transaction([&](ruvia::db_transaction& transaction) -> ruvia::task<void> {
        auto update = transaction.repository<Target>().update_builder();
        update.set(Target::column<"deleted_at">().set_now()).set(Target::column<"updated_at">().set_now()).where(activeTarget(kind, id) && (Target::column<"access_key_id">().to_expr() == common::database::uuid(accessKeyId)));
        if ((co_await update.execute()).affected_rows() == 0) {
            common::fail(kNotFoundErrorCode, kind == "mqtt" ? "MQTT 配置不存在" : "Webhook 不存在", 404);
        }
        co_await system::OutboxService::enqueueConfigEvent(transaction, kind, "deleted", id, infra::nextUuidV7(c.worker_state<common::UuidV7State>()));
    });
    co_await notifyCatalogCommitted(c);
}

ruvia::task<void> notifyCatalogCommitted(service::middleware::RequestContext& c) {
    co_await service::system::OutboxService::notifyCommitted(c);
    try {
        (void)co_await redis(c).incr(service::message::access::session::kCatalogRevisionKey);
    } catch (const std::exception& error) {
        LOG_WARN << "open access catalog revision update failed: " << error.what();
    }
}

} // namespace service::open_access
