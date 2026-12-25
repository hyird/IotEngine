#include <cstdint>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/entities/device.entity.h"
#include "service/entities/open_access.entity.h"
#include "service/modules/device_access/device_access.service.h"
#include "service/modules/device_access/device_access_policy.service.h"
#include "service/modules/device_access/device_scope_query.service.h"
#include "service/modules/open_access/authorization/authorization.internal.h"
#include "service/modules/open_access/catalog/catalog.internal.h"
#include "service/modules/open_access/open_access.error.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::open_access {

namespace sql = service::common::database;

ruvia::task<service::common::Result<std::optional<ruvia::db_predicate>>> KeyAuthorization::readScope(service::middleware::RequestContext& c, std::string_view keyAlias, std::optional<ruvia::db_expr> webhookId) {
    const auto actorResult = co_await service::device::DeviceAccessService::actor(c);
    if (!actorResult) {
        co_return service::common::err(actorResult.error());
    }
    const auto& actor = *actorResult;
    if (actor.superadmin) {
        co_return std::optional<ruvia::db_predicate>{};
    }
    const auto aclActor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!aclActor) {
        co_return service::common::err(aclActor.error());
    }
    const auto granted = [&aclActor](const ruvia::db_expr& id, std::string_view resource) {
        return ruvia::db_expr::binary(sql::text(id), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(service::auth::ResourceAcl::accessibleIdsQuery(*aclActor, resource, "read"))).is_true();
    };
    const auto owner = service::entities::OpenAccessKeyEntity::column<"created_by">(keyAlias).to_expr() == sql::uuid(actor.userId);
    const auto visible = owner || granted(service::entities::OpenAccessKeyEntity::column<"id">(keyAlias).to_expr(), "open_access_key");
    if (webhookId) {
        co_return std::optional<ruvia::db_predicate>(visible || granted(*webhookId, "open_webhook"));
    }
    co_return std::optional<ruvia::db_predicate>(visible);
}

ruvia::task<service::common::Result<service::entities::OpenAccessKeyEntity>> KeyAuthorization::requireKey(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction) {
    const auto actor = co_await service::auth::ResourceAcl::loadActor(c, c.userId);
    if (!actor) {
        co_return service::common::err(actor.error());
    }
    auto queryBuilder = db(c).repository<service::entities::OpenAccessKeyEntity>().query_builder();
    queryBuilder.select({ service::entities::OpenAccessKeyEntity::column<"name">().select(), { "status", sql::text(service::entities::OpenAccessKeyEntity::column<"status">().to_expr()) }, { "scopes", sql::text(service::entities::OpenAccessKeyEntity::column<"scopes">().to_expr()) }, { "expires_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::OpenAccessKeyEntity::column<"expires_at">().to_expr() }) }, service::entities::OpenAccessKeyEntity::column<"remark">().select(), { "created_by", sql::text(service::entities::OpenAccessKeyEntity::column<"created_by">().to_expr()) } }).where((service::entities::OpenAccessKeyEntity::column<"id">().to_expr() == sql::uuid(id)) && service::entities::OpenAccessKeyEntity::column<"deleted_at">().is_null());
    auto row = co_await queryBuilder.get_first();
    if (!row) {
        co_return service::common::err(kNotFoundErrorCode, "调用配置不存在", 404);
    }
    if (!actor->superadmin && row->get<"created_by">() != actor->userId &&
        !co_await service::auth::ResourceAcl::hasAccess(c, *actor, "open_access_key", id, requiredAction)) {
        co_return service::common::err(kForbiddenErrorCode, "无权访问该调用配置", 403);
    }
    co_return std::move(*row);
}

ruvia::task<service::common::Result<KeyState>> KeyAuthorization::loadKey(service::middleware::RequestContext& c, std::string_view id, std::string_view requiredAction) {
    auto row = co_await requireKey(c, id, requiredAction);
    if (!row) {
        co_return service::common::err(std::move(row.error()));
    }
    KeyState state;
    state.name = std::move(*row).take<"name">();
    state.status = std::move(*row).take<"status">();
    state.scopes = parseStringArray(row->get<"scopes">());
    if (row->has_value<"expires_at">()) {
        state.expiresAt = std::move(*row).take<"expires_at">();
    }
    if (row->has_value<"remark">()) {
        state.remark = std::move(*row).take<"remark">();
    }
    auto devicesQueryBuilder = db(c).repository<service::entities::OpenAccessKeyDeviceEntity>().query_builder();
    devicesQueryBuilder.select({ { "device_id", sql::text(service::entities::OpenAccessKeyDeviceEntity::column<"device_id">().to_expr()) } }).where(service::entities::OpenAccessKeyDeviceEntity::column<"access_key_id">().to_expr() == sql::uuid(id)).order_by(service::entities::OpenAccessKeyDeviceEntity::column<"device_id">().to_expr());
    state.deviceIds = co_await devicesQueryBuilder.get_scalars<std::string>();
    co_return state;
}

ruvia::task<service::common::Result<void>> KeyAuthorization::ensureDevicesAccessible(service::middleware::RequestContext& c, const std::vector<std::string>& ids, bool requireOperate) {
    const auto actorResult = co_await service::device::DeviceAccessService::actor(c);
    if (!actorResult) {
        co_return service::common::err(actorResult.error());
    }
    const auto& actor = *actorResult;
    const auto minimum = requireOperate ? service::device::DeviceAccessPolicy::kCommandLevel : service::device::DeviceAccessLevel::view;
    auto queryBuilder = service::device::DeviceScopeQuery::visibleDevices(db(c), actor, "d", minimum);
    queryBuilder.select({ { "value0", ruvia::db_expr::count() } }).where(service::entities::DeviceEntity::column<"id">("d").in(ids));
    const auto visible = (co_await queryBuilder.get_scalar<std::int64_t>()).value_or(-1);
    if (visible != static_cast<std::int64_t>(ids.size())) {
        co_return service::common::err(kForbiddenErrorCode, requireOperate ? "所选设备中包含无控制权限的设备" : "所选设备中包含无访问权限的设备", 403);
    }
    co_return service::common::Result<void>{};
}

} // namespace service::open_access
