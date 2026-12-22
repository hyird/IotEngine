#include "service/modules/device_access/device_access.service.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/modules/device/device.tables.entity.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/role/role.service.h"
#include "service/utils/number.h"

namespace service::device {

namespace {

namespace sql = service::common::database;

constexpr std::int64_t rankValueOf(DeviceAccessLevel level) {
    return static_cast<std::int64_t>(level);
}

constexpr std::string_view accessLevelName(DeviceAccessLevel level) {
    switch (level) {
        case DeviceAccessLevel::owner:
            return "owner";
        case DeviceAccessLevel::operate:
            return "operate";
        case DeviceAccessLevel::view:
            return "view";
        case DeviceAccessLevel::none:
            return "none";
    }
    return "none";
}

ruvia::task<bool> remoteControl(ruvia::db_executor database, std::string_view deviceId) {
    using Device = entities::DeviceEntity;
    auto query = database.repository<Device>().query_builder();
    query.select({ { "remote_control", DeviceAccessService::remoteControlEnabled(Device::column<"protocol_params">().to_expr()) } })
        .where(sql::activeId<Device>(deviceId));
    const auto enabled = co_await query.get_scalar<bool>();
    if (!enabled) {
        service::common::fail(18001, "设备不存在", 404);
    }
    co_return *enabled;
}

} // namespace

ruvia::task<DeviceActor> DeviceAccessService::actor(service::middleware::RequestContext& c, std::string_view userId) {
    auto load = [&c, userId]() {
        return resolveActor(c, userId);
    };
    co_return co_await c.authorization<DeviceActor>("device-actor:" + std::string(userId), std::move(load));
}

ruvia::task<DeviceActor> DeviceAccessService::resolveActor(service::middleware::RequestContext& c, std::string_view userId) {
    using Roles = role::RoleService;
    auto access = co_await Roles::authority(db(c), userId, Roles::Scope::Device);
    DeviceActor result;
    result.userId = userId;
    result.departmentId = std::move(access.departmentId);
    result.departmentPath = std::move(access.departmentPath);
    result.superadmin = access.superadmin;
    result.canEdit = access.allows("iot:device:edit");
    result.canDelete = access.allows("iot:device:delete");
    result.canShare = access.allows("iot:device:share");
    result.canCommand = access.allows("iot:device:command");
    result.canGroupShare = access.allows("iot:device-group:share");
    co_return result;
}

ruvia::task<DeviceActor> DeviceAccessService::requireGroupOwner(service::middleware::RequestContext& c, std::string_view groupId, std::string_view userId) {
    auto currentActor = co_await actor(c, userId);
    using Group = entities::DeviceGroupEntity;
    auto query = db(c).repository<Group>().query_builder();
    query.select({ { "created_by", sql::text(Group::column<"created_by">().to_expr()) } }).where(sql::activeId<Group>(groupId));
    const auto ownerId = co_await query.get_scalar<std::string>();
    if (!ownerId) {
        service::common::fail(18007, "设备分组不存在", 404);
    }
    if (!currentActor.superadmin && *ownerId != currentActor.userId) {
        service::common::fail(18015, "只能分享自己创建的设备分组", 403);
    }
    co_return currentActor;
}

ruvia::task<DeviceAccessDecision> DeviceAccessService::require(service::middleware::RequestContext& c, std::string_view deviceId, DeviceAccessLevel minimum, std::string_view userId) {
    auto currentActor = co_await actor(c, userId);
    auto queryBuilder = db(c).repository<entities::DeviceEntity>().query_builder("device");
    addScopedDevicesCtes(queryBuilder, currentActor);

    queryBuilder.select({ { kAccessRankColumn, ruvia::db_expr::table_column("device", kAccessRankColumn) } }).from_cte("scoped_device").where(entities::DeviceEntity::column<"id">("device") == deviceId);
    const auto level = rank((co_await queryBuilder.get_scalar<std::int64_t>()).value_or(0));
    if (level == DeviceAccessLevel::none) {
        service::common::fail(18001, "设备不存在", 404);
    }
    if (level < minimum) {
        service::common::fail(18005, "设备权限不足", 403);
    }
    co_return DeviceAccessDecision{ std::move(currentActor), level };
}

ruvia::task<DeviceActor> DeviceAccessService::requireAll(service::middleware::RequestContext& c, std::span<const std::string> deviceIds, DeviceAccessLevel minimum, std::string_view userId) {
    auto currentActor = co_await actor(c, userId);
    if (deviceIds.empty()) {
        co_return currentActor;
    }
    std::vector<std::string_view> uniqueIds(deviceIds.begin(), deviceIds.end());
    std::ranges::sort(uniqueIds);
    uniqueIds.erase(std::unique(uniqueIds.begin(), uniqueIds.end()), uniqueIds.end());
    auto queryBuilder = db(c).repository<entities::DeviceEntity>().query_builder("device");
    addScopedDevicesCtes(queryBuilder, currentActor);
    queryBuilder
        .select({ { kAccessRankColumn, ruvia::db_expr::table_column("device", kAccessRankColumn) } })
        .from_cte("scoped_device")
        .where(entities::DeviceEntity::column<"id">("device").in(uniqueIds));
    const auto ranks = co_await queryBuilder.get_scalars<std::int64_t>();
    if (ranks.size() != uniqueIds.size()) {
        service::common::fail(18001, "设备不存在", 404);
    }
    for (const auto value : ranks) {
        const auto level = rank(value);
        if (level == DeviceAccessLevel::none) {
            service::common::fail(18001, "设备不存在", 404);
        }
        if (level < minimum) {
            service::common::fail(18005, "设备权限不足", 403);
        }
    }
    co_return currentActor;
}

ruvia::task<void> DeviceAccessService::requireCommand(service::middleware::RequestContext& c, std::string_view deviceId) {
    const auto access = co_await require(c, deviceId, DeviceAccessLevel::operate, c.userId);
    const auto enabled = co_await remoteControl(db(c), deviceId);
    if (!capabilities(access.actor, access.level, enabled).canCommand) {
        service::common::fail(18005, "设备未开启远程控制或当前账号无下发权限", 403);
    }
}

ruvia::task<void> DeviceAccessService::requireRemoteControl(ruvia::db_executor database, std::string_view deviceId) {
    if (!(co_await remoteControl(database, deviceId))) {
        service::common::fail(18005, "设备未开启远程控制", 403);
    }
}

DeviceAccessService::ScopedDevicesCtes DeviceAccessService::buildScopedDevicesCtes(const DeviceActor& actor) {
    using Group = entities::DeviceGroupEntity;
    using Device = entities::DeviceEntity;

    ScopedDevicesCtes ctes{};
    ruvia::db_query sharedRecursive;
    ctes.sharedGroupAccess
        .select({ Group::column<"id">("granted_group").to_expr(), accessLevelRank(ruvia::db_expr::table_column("access_grant", "actions")) })
        .from(auth::ResourceAcl::matchingGrants(actor.userId, actor.departmentPath, "device_group"), "access_grant")
        .join(ruvia::db_join_type::inner, Group::table_name(), "granted_group", sql::text(Group::column<"id">("granted_group").to_expr()) == ruvia::db_expr::table_column("access_grant", "resource_id") && Group::column<"deleted_at">("granted_group").is_null())
        .where(sql::boolean(actor.superadmin).is_false());
    sharedRecursive
        .select({ Group::column<"id">("child").to_expr(), ruvia::db_expr::table_column("shared", kAccessRankColumn) })
        .from(Group::table_name(), "child")
        .join(ruvia::db_join_type::inner, "shared_group_access", "shared", ruvia::db_expr::table_column("shared", "group_id") == Group::column<"parent_id">("child").to_expr())
        .where(Group::column<"deleted_at">("child").is_null());
    ctes.sharedGroupAccess.combine(ruvia::db_set_operation::union_, sharedRecursive);

    ctes.groupAccess
        .select({ ruvia::db_expr::column("group_id"), (ruvia::db_expr::max)(ruvia::db_expr::column(kAccessRankColumn)).as("access_rank") })
        .from("shared_group_access")
        .group_by({ ruvia::db_expr::column("group_id") });

    ctes.deviceAccess
        .select({ ruvia::db_expr::table_column("access_grant", "resource_id").as("device_id"), (ruvia::db_expr::max)(accessLevelRank(ruvia::db_expr::table_column("access_grant", "actions"))).as("access_rank") })
        .from(auth::ResourceAcl::matchingGrants(actor.userId, actor.departmentPath, "device"), "access_grant")
        .where(sql::boolean(actor.superadmin).is_false())
        .group_by({ ruvia::db_expr::table_column("access_grant", "resource_id") });

    const auto owned = sql::boolean(actor.superadmin).is_true() || (Device::column<"created_by">("source").to_expr() == sql::uuid(actor.userId));
    const auto inherited = ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("device_access", kAccessRankColumn), sql::integer(0) }), ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("group_access", kAccessRankColumn), sql::integer(0) }) });
    ctes.scopedDevice
        .select({ Device::column<"id">("source").to_expr(), Device::column<"name">("source").to_expr(), Device::column<"link_id">("source").to_expr(), Device::column<"protocol_config_id">("source").to_expr(), Device::column<"group_id">("source").to_expr(), Device::column<"status">("source").to_expr(), Device::column<"protocol_params">("source").to_expr(), Device::column<"remark">("source").to_expr(), Device::column<"created_by">("source").to_expr(), Device::column<"created_at">("source").to_expr(), Device::column<"updated_at">("source").to_expr(), Device::column<"deleted_at">("source").to_expr(), Device::column<"protocol_address">("source").to_expr(), Device::column<"debug_enabled">("source").to_expr(), ruvia::db_expr::case_when({ { owned, sql::integer(4) } }, inherited) })
        .from(Device::table_name(), "source")
        .join(ruvia::db_join_type::left, "device_access", "device_access", ruvia::db_expr::table_column("device_access", "device_id") == sql::text(Device::column<"id">("source").to_expr()))
        .join_using(ruvia::db_join_type::left, "group_access", { Device::column_name<"group_id">() })
        .where(Device::column<"deleted_at">("source").is_null());

    return ctes;
}

DeviceAccessService::VisibleGroupsCtes DeviceAccessService::buildVisibleGroupsCtes(const DeviceActor& actor) {
    using Group = entities::DeviceGroupEntity;
    using Device = entities::DeviceEntity;

    VisibleGroupsCtes ctes{};
    ruvia::db_query sharedRecursive;
    ctes.sharedGroupTree
        .select(Group::column<"id">("granted_group").to_expr())
        .from(auth::ResourceAcl::matchingGrants(actor.userId, actor.departmentPath, "device_group"), "access_grant")
        .join(ruvia::db_join_type::inner, Group::table_name(), "granted_group", sql::text(Group::column<"id">("granted_group").to_expr()) == ruvia::db_expr::table_column("access_grant", "resource_id") && Group::column<"deleted_at">("granted_group").is_null());
    sharedRecursive
        .select(Group::column<"id">("child").to_expr())
        .from(Group::table_name(), "child")
        .join(ruvia::db_join_type::inner, "shared_group_tree", "parent", ruvia::db_expr::table_column("parent", "id") == Group::column<"parent_id">("child").to_expr())
        .where(Group::column<"deleted_at">("child").is_null());
    ctes.sharedGroupTree.combine(ruvia::db_set_operation::union_, sharedRecursive);

    ctes.visibleGroup
        .select(Device::column<"group_id">("scoped").to_expr())
        .from("scoped_device", "scoped")
        .where((ruvia::db_expr::table_column("scoped", kAccessRankColumn) > sql::integer(0)) && Device::column<"group_id">("scoped").is_not_null());
    ruvia::db_query ownedGroups;
    ownedGroups.select(Group::column<"id">("owned").to_expr())
        .from(Group::table_name(), "owned")
        .where(Group::column<"deleted_at">("owned").is_null() && (sql::boolean(actor.superadmin).is_true() || (Group::column<"created_by">("owned").to_expr() == sql::uuid(actor.userId))));
    ruvia::db_query sharedGroups;
    sharedGroups.select(ruvia::db_expr::table_column("shared", "id"))
        .from("shared_group_tree", "shared");
    ctes.visibleGroup.combine(ruvia::db_set_operation::union_, ownedGroups)
        .combine(ruvia::db_set_operation::union_, sharedGroups);

    ruvia::db_query parents;
    parents.select(Group::column<"parent_id">("parent").to_expr())
        .from(Group::table_name(), "parent")
        .join(ruvia::db_join_type::inner, "visible_group", "visible", ruvia::db_expr::table_column("visible", "id") == Group::column<"id">("parent").to_expr())
        .where(Group::column<"parent_id">("parent").is_not_null() && Group::column<"deleted_at">("parent").is_null());
    ctes.visibleGroup.combine(ruvia::db_set_operation::union_, parents);

    return ctes;
}

ruvia::db_expr DeviceAccessService::accessLevelRank(const ruvia::db_expr& level) {
    const auto has = [&](std::string_view action) {
        return ruvia::pg_expr::json_has_key(level, action);
    };
    return ruvia::db_expr::case_when(
        {
            { has("manage"), sql::integer(4) },
            { ruvia::pg_expr::json_has_any_key(level, { "control", "write" }), sql::integer(2) },
            { has("read"), sql::integer(1) },
        },
        sql::integer(0)
    );
}

ruvia::db_expr DeviceAccessService::remoteControlEnabled(const ruvia::db_expr& params) {
    const std::string_view key = "remote_control";
    const auto hasKey = ruvia::pg_expr::json_has_key(params, key);
    const auto value = ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(params, "remote_control"), ruvia::db_expr::value("") }) });
    return ruvia::db_expr::case_when({ { hasKey, ruvia::db_expr::case_when({ { value == "true", sql::boolean(true) }, { value == "t", sql::boolean(true) }, { value == "1", sql::boolean(true) }, { value == "yes", sql::boolean(true) }, { value == "y", sql::boolean(true) }, { value == "on", sql::boolean(true) } }, sql::boolean(false)) } }, sql::boolean(true));
}

DeviceAccessCapabilities DeviceAccessService::capabilities(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl) {
    const auto rankValue = rankValueOf(level);
    DeviceAccessCapabilities result;
    result.canEdit = actor.canEdit && level == DeviceAccessLevel::owner;
    result.canDelete = actor.canDelete && level == DeviceAccessLevel::owner;
    result.canShare = actor.canShare && level == DeviceAccessLevel::owner;
    result.canCommand = actor.canCommand && remoteControl &&
        rankValue >= rankValueOf(DeviceAccessLevel::operate);
    result.accessLevel = accessLevelName(level);
    return result;
}

DeviceAccessLevel DeviceAccessService::rank(std::string_view value) {
    return rank(service::utils::parseInt64(std::optional<std::string_view>{ value }).value_or(0));
}

DeviceAccessLevel DeviceAccessService::rank(std::int64_t parsed) {
    if (parsed >= rankValueOf(DeviceAccessLevel::owner)) {
        return DeviceAccessLevel::owner;
    }
    if (parsed == rankValueOf(DeviceAccessLevel::operate)) {
        return DeviceAccessLevel::operate;
    }
    if (parsed == rankValueOf(DeviceAccessLevel::view)) {
        return DeviceAccessLevel::view;
    }
    return DeviceAccessLevel::none;
}

} // namespace service::device
