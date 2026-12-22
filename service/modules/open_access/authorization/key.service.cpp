#include <cstdint>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_access_policy.service.h"
#include "service/modules/device_access/device_scope_query.service.h"
#include "service/modules/open_access/authorization/authorization.internal.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/open_access/open_access.tables.entity.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::open_access {

namespace sql = service::common::database;

ruvia::task<std::optional<ruvia::db_predicate>> KeyAuthorization::readScope(service::middleware::RequestContext& c, std::string_view keyAlias, std::optional<ruvia::db_expr> webhookId) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c);
    if (actor.superadmin) {
        co_return std::nullopt;
    }
    const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    const auto granted = [&aclActor](const ruvia::db_expr& id, std::string_view resource) {
        return ruvia::db_expr::binary(sql::text(id), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(aclActor, resource, "read"))).is_true();
    };
    const auto owner = entities::OpenAccessKeyEntity::column<"created_by">(keyAlias).to_expr() == sql::uuid(actor.userId);
    const auto visible = owner || granted(entities::OpenAccessKeyEntity::column<"id">(keyAlias).to_expr(), "open_access_key");
    if (webhookId) {
        co_return visible || granted(*webhookId, "open_webhook");
    }
    co_return visible;
}

ruvia::task<entities::OpenAccessKeyEntity> KeyAuthorization::requireKey(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction) {
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    auto queryBuilder = db(c).repository<entities::OpenAccessKeyEntity>().query_builder();
    queryBuilder.select({ entities::OpenAccessKeyEntity::column<"name">().select(), { "status", sql::text(entities::OpenAccessKeyEntity::column<"status">().to_expr()) }, { "scopes", sql::text(entities::OpenAccessKeyEntity::column<"scopes">().to_expr()) }, { "expires_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::OpenAccessKeyEntity::column<"expires_at">().to_expr() }) }, entities::OpenAccessKeyEntity::column<"remark">().select(), { "created_by", sql::text(entities::OpenAccessKeyEntity::column<"created_by">().to_expr()) } }).where((entities::OpenAccessKeyEntity::column<"id">().to_expr() == sql::uuid(id)) && entities::OpenAccessKeyEntity::column<"deleted_at">().is_null());
    auto row = co_await queryBuilder.get_first();
    if (!row) {
        service::common::fail(kNotFoundErrorCode, "调用配置不存在", 404);
    }
    if (!actor.superadmin && row->get<"created_by">() != actor.userId &&
        !co_await service::auth::ResourceAcl::hasAccess(c, actor, "open_access_key", id, requiredAction)) {
        service::common::fail(kForbiddenErrorCode, "无权访问该调用配置", 403);
    }
    co_return std::move(*row);
}

ruvia::task<KeyState> KeyAuthorization::loadKey(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction) {
    auto row = co_await requireKey(c, id, requiredAction);
    KeyState state;
    state.name = std::move(row).take<"name">();
    state.status = std::move(row).take<"status">();
    state.scopes = parseStringArray(row.get<"scopes">());
    if (row.has_value<"expires_at">()) {
        state.expiresAt = std::move(row).take<"expires_at">();
    }
    if (row.has_value<"remark">()) {
        state.remark = std::move(row).take<"remark">();
    }
    auto devicesQueryBuilder = db(c).repository<entities::OpenAccessKeyDeviceEntity>().query_builder();
    devicesQueryBuilder.select({ { "device_id", sql::text(entities::OpenAccessKeyDeviceEntity::column<"device_id">().to_expr()) } }).where(entities::OpenAccessKeyDeviceEntity::column<"access_key_id">().to_expr() == sql::uuid(id)).order_by(entities::OpenAccessKeyDeviceEntity::column<"device_id">().to_expr());
    state.deviceIds = co_await devicesQueryBuilder.get_scalars<std::string>();
    co_return state;
}

ruvia::task<void> KeyAuthorization::ensureDevicesAccessible(service::middleware::RequestContext& c, const std::vector<std::string>& ids, bool requireOperate) {
    const auto actor = co_await service::device::DeviceAccessService::actor(c);
    const auto minimum = requireOperate ? service::device::DeviceAccessPolicy::kCommandLevel : service::device::DeviceAccessLevel::view;
    auto queryBuilder = service::device::DeviceScopeQuery::visibleDevices(db(c), actor, "d", minimum);
    queryBuilder.select({ { "value0", ruvia::db_expr::count() } }).where(service::device::entities::DeviceEntity::column<"id">("d").in(ids));
    const auto visible = (co_await queryBuilder.get_scalar<std::int64_t>()).value_or(-1);
    if (visible != static_cast<std::int64_t>(ids.size())) {
        service::common::fail(kForbiddenErrorCode, requireOperate ? "所选设备中包含无控制权限的设备" : "所选设备中包含无访问权限的设备", 403);
    }
}

} // namespace service::open_access
