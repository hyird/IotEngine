#include "service/modules/device_access/device_scope_query.service.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <utility>

#include <ruvia/db_pg_query.h>

#include "service/common/database/expression.h"
#include "service/entities/device.entity.h"
#include "service/modules/device_access/device_access_policy.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::device {

namespace {

namespace sql = service::common::database;
using Device = service::entities::DeviceEntity;
using Group = service::entities::DeviceGroupEntity;

ruvia::db_expr levelValue(DeviceAccessLevel level) {
    return sql::integer(static_cast<std::int64_t>(level));
}

ruvia::db_expr grantRank() {
    const auto actions = ruvia::db_expr::table_column("access_grant", "actions");
    return ruvia::db_expr::case_when(
        {
            { ruvia::pg_expr::json_has_key(actions, "manage"), levelValue(DeviceAccessLevel::owner) },
            { ruvia::pg_expr::json_has_any_key(actions, { "control", "write" }), levelValue(DeviceAccessLevel::operate) },
            { ruvia::pg_expr::json_has_key(actions, "read"), levelValue(DeviceAccessLevel::view) },
        },
        levelValue(DeviceAccessLevel::none)
    );
}

ruvia::db_query inheritedGroupGrants(const DeviceActor& actor) {
    ruvia::db_query grants;
    grants.select({ Group::column<"id">("granted_group").to_expr(), grantRank() })
        .from(auth::ResourceAcl::matchingGrants(actor.userId, actor.departmentPath, "device_group"), "access_grant")
        .join(ruvia::db_join_type::inner, Group::table_name(), "granted_group", sql::text(Group::column<"id">("granted_group").to_expr()) == ruvia::db_expr::table_column("access_grant", "resource_id") && Group::column<"deleted_at">("granted_group").is_null())
        .where(sql::boolean(actor.superadmin).is_false());
    ruvia::db_query descendants;
    descendants.select({ Group::column<"id">("child").to_expr(), DeviceScopeQuery::accessRank("shared") })
        .from(Group::table_name(), "child")
        .join(ruvia::db_join_type::inner, "shared_group_access", "shared", ruvia::db_expr::table_column("shared", "group_id") == Group::column<"parent_id">("child").to_expr())
        .where(Group::column<"deleted_at">("child").is_null());
    grants.combine(ruvia::db_set_operation::union_, std::move(descendants));
    return grants;
}

ruvia::db_query rankedDevices(const DeviceActor& actor) {
    ruvia::db_query groupAccess;
    groupAccess.select({ ruvia::db_expr::column("group_id"), (ruvia::db_expr::max)(ruvia::db_expr::column("access_rank")).as("access_rank") })
        .from("shared_group_access")
        .group_by({ ruvia::db_expr::column("group_id") });

    ruvia::db_query deviceAccess;
    deviceAccess.select({ ruvia::db_expr::table_column("access_grant", "resource_id").as("device_id"), (ruvia::db_expr::max)(grantRank()).as("access_rank") })
        .from(auth::ResourceAcl::matchingGrants(actor.userId, actor.departmentPath, "device"), "access_grant")
        .where(sql::boolean(actor.superadmin).is_false())
        .group_by({ ruvia::db_expr::table_column("access_grant", "resource_id") });

    const auto owned = sql::boolean(actor.superadmin).is_true() || (Device::column<"created_by">("source").to_expr() == sql::uuid(actor.userId));
    const auto noGrant = levelValue(DeviceAccessLevel::none);
    const auto inherited = ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ DeviceScopeQuery::accessRank("device_access"), noGrant }), ruvia::db_expr::coalesce({ DeviceScopeQuery::accessRank("group_access"), noGrant }) });
    const auto rank = ruvia::db_expr::case_when({ { owned, levelValue(DeviceAccessLevel::owner) } }, inherited);
    ruvia::db_query ranked;
    ranked.select({ ruvia::db_selection::star("source"), rank.as("access_rank") })
        .from(Device::table_name(), "source")
        .join(ruvia::db_join_type::left, "device_access", "device_access", ruvia::db_expr::table_column("device_access", "device_id") == sql::text(Device::column<"id">("source").to_expr()))
        .join_using(ruvia::db_join_type::left, "group_access", { Device::column_name<"group_id">() })
        .where(Device::column<"deleted_at">("source").is_null());

    const std::array<ruvia::borrowed_text, 2> sharedCols{ { "group_id", "access_rank" } };
    ruvia::db_query result;
    result.with("shared_group_access", inheritedGroupGrants(actor), { .recursive_ = true, .columns_ = sharedCols })
        .with("group_access", std::move(groupAccess))
        .with("device_access", std::move(deviceAccess))
        .with("ranked_device", std::move(ranked));
    return result;
}

ruvia::db_predicate permits(std::string_view alias, DeviceAccessLevel minimum) {
    return DeviceScopeQuery::accessRank(alias) >= levelValue((std::max)(minimum, DeviceAccessLevel::view));
}

ruvia::db_query visibleGroupIds(const DeviceActor& actor) {
    ruvia::db_query visible;
    visible.select(ruvia::db_expr::column("group_id")).from("visible_counts");
    ruvia::db_query ownedGroups;
    ownedGroups.select(Group::column<"id">("owned").to_expr())
        .from(Group::table_name(), "owned")
        .where(Group::column<"deleted_at">("owned").is_null() && (sql::boolean(actor.superadmin).is_true() || (Group::column<"created_by">("owned").to_expr() == sql::uuid(actor.userId))));
    // A shared empty group and all its descendants remain visible even without a device.
    ruvia::db_query sharedGroups;
    sharedGroups.select(ruvia::db_expr::column("group_id")).from("group_access");
    visible.combine(ruvia::db_set_operation::union_, std::move(ownedGroups))
        .combine(ruvia::db_set_operation::union_, std::move(sharedGroups));

    ruvia::db_query parents;
    parents.select(Group::column<"parent_id">("parent").to_expr())
        .from(Group::table_name(), "parent")
        .join(ruvia::db_join_type::inner, "visible_group", "visible", ruvia::db_expr::table_column("visible", "id") == Group::column<"id">("parent").to_expr())
        .where(Group::column<"parent_id">("parent").is_not_null() && Group::column<"deleted_at">("parent").is_null());
    visible.combine(ruvia::db_set_operation::union_, std::move(parents));
    return visible;
}

} // namespace

ruvia::db_query_builder<service::entities::DeviceEntity> DeviceScopeQuery::visibleDevices(ruvia::db_executor database, const DeviceActor& actor, std::string_view alias, DeviceAccessLevel minimum) {
    auto visible = rankedDevices(actor);
    visible.select(ruvia::db_selection::star("d")).from("ranked_device", "d").where(permits("d", minimum));
    auto builder = database.repository<Device>().query_builder(alias);
    builder.with("visible_device", visible).from_cte("visible_device");
    return builder;
}

ruvia::db_query DeviceScopeQuery::visibleIds(const DeviceActor& actor) {
    auto visible = rankedDevices(actor);
    visible.select(Device::column<"id">("d").to_expr()).from("ranked_device", "d").where(permits("d", DeviceAccessLevel::view));
    return visible;
}

ruvia::db_query DeviceScopeQuery::visibleGroups(const DeviceActor& actor) {
    auto groups = rankedDevices(actor);
    const auto groupId = Device::column<"group_id">("d");
    ruvia::db_query counts;
    counts.select({ groupId.to_expr(), ruvia::db_expr::count().as("device_count") })
        .from("ranked_device", "d")
        .where(groupId.is_not_null() && permits("d", DeviceAccessLevel::view))
        .group_by({ groupId.to_expr() });
    const std::array<ruvia::borrowed_text, 1> idCols{ { "id" } };
    groups.with("visible_counts", std::move(counts))
        .with("visible_group", visibleGroupIds(actor), { .recursive_ = true, .columns_ = idCols });
    const auto count = ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("counts", "device_count"), sql::integer(0) });
    groups.select({ ruvia::db_selection::star("g"), count.as("device_count") })
        .from(Group::table_name(), "g")
        .join(ruvia::db_join_type::inner, "visible_group", "visible", ruvia::db_expr::table_column("visible", "id") == Group::column<"id">("g").to_expr())
        .join(ruvia::db_join_type::left, "visible_counts", "counts", ruvia::db_expr::table_column("counts", "group_id") == Group::column<"id">("g").to_expr())
        .where(Group::column<"deleted_at">("g").is_null());
    return groups;
}

ruvia::db_expr DeviceScopeQuery::accessRank(std::string_view alias) {
    return ruvia::db_expr::table_column(alias, "access_rank");
}

ruvia::db_expr DeviceScopeQuery::remoteControlEnabled(const ruvia::db_expr& params) {
    constexpr std::string_view key = "remote_control";
    const auto hasKey = ruvia::pg_expr::json_has_key(params, key);
    const auto value = ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(params, key), ruvia::db_expr::value("") }) });
    return ruvia::db_expr::case_when({ { hasKey, ruvia::db_expr::case_when({ { value == "true", sql::boolean(true) }, { value == "t", sql::boolean(true) }, { value == "1", sql::boolean(true) }, { value == "yes", sql::boolean(true) }, { value == "y", sql::boolean(true) }, { value == "on", sql::boolean(true) } }, sql::boolean(false)) } }, sql::boolean(true));
}

ruvia::db_expr DeviceScopeQuery::allowsKeyCommand(std::string_view alias) {
    return permits(alias, DeviceAccessPolicy::kCommandLevel) && remoteControlEnabled(Device::column<"protocol_params">(alias).to_expr()).is_true();
}

} // namespace service::device
