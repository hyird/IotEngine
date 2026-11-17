#pragma once

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <db_executor.h>
#include <db_query.h>
#include <db_repository.h>
#include <exception>
#include <map>
#include <memory>
#include <memory_resource>
#include <model.h>
#include <optional>
#include <redis_executor.h>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/message.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.types.h"
#include "service/modules/edge_node/edge_node.entity.h"
#include "service/modules/edge_node/edge_node.service.h"
#include "service/modules/link/link.entity.h"
#include "service/modules/link/link.service.h"
#include "service/modules/protocol/protocol.entity.h"
#include "service/modules/protocol/protocol.service.h"
#include "service/modules/protocol/protocol.types.h"
#include "service/modules/system/auth/auth.entity.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/dept/dept.entity.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/json.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/rpc_client.h"
#include "service/utils/uuid.h"

namespace service::device {

namespace db = service::common::database;

// CTE/派生列名（非实体列）。
inline constexpr std::string_view kAccessRankColumn = "access_rank";
inline constexpr std::string_view kNormalizedValuesColumn = "normalized_values";
inline constexpr std::string_view kSubjectTypeColumn = "subject_type";
inline constexpr std::string_view kSubjectIdColumn = "subject_id";
inline constexpr std::string_view kSubjectNameColumn = "subject_name";
inline constexpr std::string_view kInheritedColumn = "inherited";
inline constexpr std::string_view kJsonEachKeyColumn = "key";
inline constexpr std::string_view kJsonEachValueColumn = "value";

class DeviceAccessService {
  public:
    static DeviceAccessService& instance() {
        static thread_local DeviceAccessService service;
        return service;
    }

    // The caller's data scope. Live connections share it until the next
    // authorization change; other requests resolve it per call.
    template <typename Context>
    ruvia::task<DeviceActor> actor(Context& c, std::string_view userId) const {
        auto load = [this, &c, userId]() {
            return resolveActor(c, userId);
        };
        if constexpr (requires { c.template authorization<DeviceActor>(std::string{}, load); }) {
            co_return co_await c.template authorization<DeviceActor>("device-actor:" + std::string(userId), load);
        } else {
            co_return co_await load();
        }
    }

    template <typename Context>
    ruvia::task<DeviceActor> resolveActor(Context& c, std::string_view userId) const {
        ruvia::db_query query;
        const auto roleCode = ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"code">(), "role");
        const auto isSuperadmin = ruvia::db_expr::binary(roleCode, ruvia::db_binary_operator::equal, ruvia::db_expr::value("superadmin"));
        const auto permissions = ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"permissions">(), "role");
        const auto hasWildcard = ruvia::db_expr::binary(permissions, ruvia::db_binary_operator::json_has_key, db::text(query, "*"));
        const auto permission = [&](std::string_view value) {
            return ruvia::db_expr::binary(permissions, ruvia::db_binary_operator::json_has_key, db::text(query, value));
        };
        const auto capability = [&](std::string_view value) {
            return ruvia::db_expr::binary(ruvia::db_expr::binary(isSuperadmin, ruvia::db_binary_operator::or_, hasWildcard), ruvia::db_binary_operator::or_, permission(value));
        };
        const auto boolOr = [&](const ruvia::db_expr& expression) {
            return ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("bool_or", { expression }), db::boolean(query, false) });
        };
        auto queryBuilder = c.db().template repository<service::user::entities::UserEntity>().query_builder("actor");
        queryBuilder.select({ { "id", ruvia::db_expr::coalesce({ db::text(query, ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"id">(), "department")), ruvia::db_expr::value("") }) }, { "value1", boolOr(isSuperadmin) }, { "value2", boolOr(capability("iot:device:edit")) }, { "value3", boolOr(capability("iot:device:delete")) }, { "value4", boolOr(capability("iot:device:share")) }, { "value5", boolOr(capability("iot:device:command")) }, { "value6", boolOr(capability("iot:device-group:share")) } }).template join<service::dept::entities::DeptEntity>(ruvia::db_join_type::left, "department", ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"id">(), "department"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"department_id">(), "actor")), ruvia::db_expr::binary(ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"status">(), "department"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"deleted_at">(), "department")))).owned())).template join<service::user::entities::UserRoleEntity>(ruvia::db_join_type::left, "user_role", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserRoleEntity::column_name<"user_id">(), "user_role"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">(), "actor"))).owned())).template join<service::role::entities::RoleEntity>(ruvia::db_join_type::left, "role", ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"id">(), "role"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::user::entities::UserRoleEntity::column_name<"role_id">(), "user_role")), ruvia::db_expr::binary(ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"status">(), "role"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"deleted_at">(), "role")))).owned())).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">(), "actor"), ruvia::db_binary_operator::equal, db::uuid(query, userId)), ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"status">(), "actor"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"deleted_at">(), "actor")))).owned())).group_by({ ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">(), "actor"), ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"id">(), "department") });
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(service::common::kTokenInvalidErrorCode, "用户状态无效", 401);
        }
        const auto& row = rows.front();
        DeviceActor result;
        result.userId = userId;
        result.departmentId = std::string(row[0].value().value_or(std::string_view{}));
        result.superadmin = isTrue(row[1].value().value_or(std::string_view{}));
        result.canEdit = isTrue(row[2].value().value_or(std::string_view{}));
        result.canDelete = isTrue(row[3].value().value_or(std::string_view{}));
        result.canShare = isTrue(row[4].value().value_or(std::string_view{}));
        result.canCommand = isTrue(row[5].value().value_or(std::string_view{}));
        result.canGroupShare = isTrue(row[6].value().value_or(std::string_view{}));
        co_return result;
    }

    template <typename Context>
    ruvia::task<DeviceActor> requireGroupOwner(Context& c, std::string_view groupId, std::string_view userId) const {
        auto currentActor = co_await actor(c, userId);
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceGroupEntity>().query_builder();
        queryBuilder.select({ { "created_by", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_by">())) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(query, groupId)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">())))).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "设备分组不存在", 404);
        }
        if (!currentActor.superadmin && rows.front()[0].value().value_or(std::string_view{}) != currentActor.userId) {
            service::common::fail(17005, "只能分享自己创建的设备分组", 403);
        }
        co_return currentActor;
    }

    template <typename Context>
    ruvia::task<DeviceAccessDecision> require(Context& c, std::string_view deviceId, DeviceAccessLevel minimum, std::string_view userId) const {
        auto currentActor = co_await actor(c, userId);
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("device");
        addScopedDevicesCtes(queryBuilder, query, currentActor);

        queryBuilder.select({ { "value0", ruvia::db_expr::column(kAccessRankColumn, "device") } }).from_cte("scoped_device").where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device"), ruvia::db_binary_operator::equal, db::uuid(query, deviceId))).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        const auto level = rank(rows.front()[0].value().value_or(std::string_view{}));
        if (level == DeviceAccessLevel::none) {
            service::common::fail(18001, "设备不存在", 404);
        }
        if (level < minimum) {
            service::common::fail(18005, "设备权限不足", 403);
        }
        co_return DeviceAccessDecision{ std::move(currentActor), level };
    }

    // Append the actor-scoped device relations to a query.  The CTEs are deliberately public
    // so callers can compose their own projection, ordering and pagination without embedding SQL.
    static void addScopedDevicesCtes(auto& target, ruvia::db_query& query, const DeviceActor& actor) {
        ruvia::db_query shared;
        ruvia::db_query sharedRecursive;
        shared.select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"group_id">(), "access_grant")), ruvia::db_expr(accessLevelRank(shared, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"access_level">(), "access_grant"))) })
            .from(service::device::entities::DeviceGroupAccessGrantEntity::table_name(), "access_grant")
            .join(ruvia::db_join_type::inner, service::device::entities::DeviceGroupEntity::table_name(), db::andAll(shared, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "granted_group"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"group_id">(), "access_grant")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">(), "granted_group"))), "granted_group")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(shared, ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"user_id">(), "access_grant"), ruvia::db_binary_operator::equal, db::uuid(shared, actor.userId)), ruvia::db_binary_operator::or_, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"department_id">(), "access_grant"), ruvia::db_binary_operator::equal, db::nullableUuid(shared, actor.departmentId))), ruvia::db_expr::unary(ruvia::db_unary_operator::not_, db::boolean(shared, actor.superadmin)))).owned()));
        sharedRecursive.select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "child")), ruvia::db_expr(ruvia::db_expr::column(kAccessRankColumn, "shared")) })
            .from(service::device::entities::DeviceGroupEntity::table_name(), "child")
            .join(ruvia::db_join_type::inner, "shared_group_access", ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"group_id">(), "shared"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"parent_id">(), "child")), "shared")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">(), "child"))).owned()));
        shared.combine(ruvia::db_set_operation::union_, sharedRecursive);

        const std::array<ruvia::borrowed_text, 2> sourceColumns1{ { "group_id", "access_rank" } };
        target.with("shared_group_access", shared, { .recursive_ = true, .columns_ = sourceColumns1 });

        ruvia::db_query groupAccess;
        groupAccess.select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">())), ruvia::db_expr(ruvia::db_expr::aggregate("max", { ruvia::db_expr::column(kAccessRankColumn) })).as("access_rank") })
            .from("shared_group_access")
            .group_by({ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">()) });
        target.with("group_access", groupAccess);

        ruvia::db_query deviceAccess;
        deviceAccess
            .select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"device_id">())), ruvia::db_expr(ruvia::db_expr::aggregate("max", { accessLevelRank(deviceAccess, ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"access_level">(), "access_grant")) })).as("access_rank") })
            .from(service::device::entities::DeviceAccessGrantEntity::table_name(), "access_grant")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(deviceAccess, ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"user_id">(), "access_grant"), ruvia::db_binary_operator::equal, db::uuid(deviceAccess, actor.userId)), ruvia::db_binary_operator::or_, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"department_id">(), "access_grant"), ruvia::db_binary_operator::equal, db::nullableUuid(deviceAccess, actor.departmentId))), ruvia::db_expr::unary(ruvia::db_unary_operator::not_, db::boolean(deviceAccess, actor.superadmin)))).owned()))
            .group_by({ ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"device_id">()) });
        target.with("device_access", deviceAccess);

        ruvia::db_query scoped;
        const auto owned = ruvia::db_expr::binary(ruvia::db_expr::binary(db::boolean(scoped, actor.superadmin), ruvia::db_binary_operator::or_, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_by">(), "source"), ruvia::db_binary_operator::equal, db::uuid(scoped, actor.userId))), ruvia::db_binary_operator::equal, db::boolean(scoped, true));
        const auto inherited = ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ ruvia::db_expr::column(kAccessRankColumn, "device_access"), db::integer(scoped, 0) }), ruvia::db_expr::coalesce({ ruvia::db_expr::column(kAccessRankColumn, "group_access"), db::integer(scoped, 0) }) });
        scoped.select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_config_id">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"status">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"remark">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_by">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_at">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"updated_at">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_address">(), "source")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"debug_enabled">(), "source")), ruvia::db_expr(ruvia::db_expr::case_when({ { owned, db::integer(scoped, 4) } }, inherited)) })
            .from(service::device::entities::DeviceEntity::table_name(), "source")
            .join(ruvia::db_join_type::left, "device_access", ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"device_id">(), "device_access"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "source")), "device_access")
            .join(ruvia::db_join_type::left, "group_access", ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"group_id">(), "group_access"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">(), "source")), "group_access")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "source"))).owned()));

        const std::array<ruvia::borrowed_text, 15> sourceColumns2{ { "id", "name", "link_id", "protocol_config_id", "group_id", "status", "protocol_params", "remark", "created_by", "created_at", "updated_at", "deleted_at", "protocol_address", "debug_enabled", "access_rank" } };
        target.with("scoped_device", scoped, { .columns_ = sourceColumns2 });
    }

    static void addVisibleGroupsCtes(auto& target, ruvia::db_query& query, const DeviceActor& actor) {
        addScopedDevicesCtes(target, query, actor);
        ruvia::db_query shared;
        ruvia::db_query sharedRecursive;
        shared.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"group_id">(), "access_grant")))
            .from(service::device::entities::DeviceGroupAccessGrantEntity::table_name(), "access_grant")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"user_id">(), "access_grant"), ruvia::db_binary_operator::equal, db::uuid(shared, actor.userId)), ruvia::db_binary_operator::or_, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"department_id">(), "access_grant"), ruvia::db_binary_operator::equal, db::nullableUuid(shared, actor.departmentId)))).owned()));
        sharedRecursive.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "child")))
            .from(service::device::entities::DeviceGroupEntity::table_name(), "child")
            .join(ruvia::db_join_type::inner, "shared_group_tree", ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "parent"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"parent_id">(), "child")), "parent")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">(), "child"))).owned()));
        shared.combine(ruvia::db_set_operation::union_, sharedRecursive);

        const std::array<ruvia::borrowed_text, 1> sourceColumns3{ { "id" } };
        target.with("shared_group_tree", shared, { .recursive_ = true, .columns_ = sourceColumns3 });

        ruvia::db_query scopedGroups;
        scopedGroups.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">(), "scoped")))
            .from("scoped_device", "scoped")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(scopedGroups, ruvia::db_expr::binary(ruvia::db_expr::column(kAccessRankColumn, "scoped"), ruvia::db_binary_operator::greater, db::integer(scopedGroups, 0)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">(), "scoped")))).owned()));
        ruvia::db_query ownedGroups;
        ownedGroups.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "owned")))
            .from(service::device::entities::DeviceGroupEntity::table_name(), "owned")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(ownedGroups, ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">(), "owned")), ruvia::db_expr::binary(ruvia::db_expr::binary(db::boolean(ownedGroups, actor.superadmin), ruvia::db_binary_operator::or_, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_by">(), "owned"), ruvia::db_binary_operator::equal, db::uuid(ownedGroups, actor.userId))), ruvia::db_binary_operator::equal, db::boolean(ownedGroups, true)))).owned()));
        ruvia::db_query sharedGroups;
        sharedGroups.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "shared")))
            .from("shared_group_tree", "shared");
        scopedGroups.combine(ruvia::db_set_operation::union_, ownedGroups)
            .combine(ruvia::db_set_operation::union_, sharedGroups);

        ruvia::db_query parents;
        parents.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"parent_id">(), "parent")))
            .from(service::device::entities::DeviceGroupEntity::table_name(), "parent")
            .join(ruvia::db_join_type::inner, "visible_group", ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "visible"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "parent")), "visible")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(parents, ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"parent_id">(), "parent")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">(), "parent")))).owned()));
        scopedGroups.combine(ruvia::db_set_operation::union_, parents);

        const std::array<ruvia::borrowed_text, 1> sourceColumns4{ { "id" } };
        target.with("visible_group", scopedGroups, { .recursive_ = true, .columns_ = sourceColumns4 });
    }

    static ruvia::db_expr accessLevelRank(ruvia::db_query& query, const ruvia::db_expr& level) {
        return ruvia::db_expr::case_when({ { ruvia::db_expr::binary(level, ruvia::db_binary_operator::equal, ruvia::db_expr::value("operate")), db::integer(query, 2) }, { ruvia::db_expr::binary(level, ruvia::db_binary_operator::equal, ruvia::db_expr::value("view")), db::integer(query, 1) } }, db::integer(query, 0));
    }

    static ruvia::db_expr remoteControlEnabled(ruvia::db_query& query, const ruvia::db_expr& params) {
        const auto key = db::text(query, "remote_control");
        const auto hasKey = ruvia::db_expr::binary(params, ruvia::db_binary_operator::json_has_key, key);
        const auto value = ruvia::db_expr::call("lower", { ruvia::db_expr::coalesce({ ruvia::db_expr::binary(params, ruvia::db_binary_operator::json_get_text, key), ruvia::db_expr::value("") }) });
        return ruvia::db_expr::case_when({ { hasKey, ruvia::db_expr::case_when({ { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("true")), db::boolean(query, true) }, { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("t")), db::boolean(query, true) }, { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("1")), db::boolean(query, true) }, { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("yes")), db::boolean(query, true) }, { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("y")), db::boolean(query, true) }, { ruvia::db_expr::binary(value, ruvia::db_binary_operator::equal, ruvia::db_expr::value("on")), db::boolean(query, true) } }, db::boolean(query, false)) } }, db::boolean(query, true));
    }

    static DeviceCapabilities capabilities(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl) {
        const auto rankValue = static_cast<std::int64_t>(level);
        DeviceCapabilities result;
        result.canEdit = actor.canEdit && level == DeviceAccessLevel::owner;
        result.canDelete = actor.canDelete && level == DeviceAccessLevel::owner;
        result.canShare = actor.canShare && level == DeviceAccessLevel::owner;
        result.canCommand = actor.canCommand && remoteControl &&
            rankValue >= rankValueOf(DeviceAccessLevel::operate);
        result.accessLevel = name(level);
        return result;
    }

    static DeviceAccessLevel rank(std::string_view value) {
        const auto parsed =
            service::utils::parseInt64(std::optional<std::string_view>{ value }).value_or(0);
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

  private:
    static bool isTrue(std::string_view value) { return value == "t" || value == "true"; }

    static constexpr std::int64_t rankValueOf(DeviceAccessLevel level) {
        return static_cast<std::int64_t>(level);
    }

    static constexpr std::string_view name(DeviceAccessLevel level) {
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
};

using DeviceItems = std::map<std::string, DeviceItemDto*, std::less<>>;

// 命令状态与可写命令目录归 command 模块（command 依赖 device）。设备详情与设备事件流的
// commands 频道经应用入口按 Worker 注入的端口读取，device 不反向依赖 command。
struct DeviceCommandPort final {
    ruvia::task<DeviceCommandStatusesDto> (*statuses)(service::middleware::RequestContext&, std::string_view commandIds) = nullptr;
    ruvia::task<void> (*fillOperations)(service::middleware::RequestContext&, const DeviceItems&, std::optional<std::string_view> onlyDevice) = nullptr;
};

template <typename Context>
const DeviceCommandPort& deviceCommandPort(Context& c) {
    const auto& port = c.template worker_state<DeviceCommandPort>();
    if (port.statuses == nullptr || port.fillOperations == nullptr) {
        service::common::fail(service::common::kServerErrorCode, "设备命令能力未装配", 500);
    }
    return port;
}

class DeviceService {
  public:
    static DeviceService& instance() {
        static thread_local DeviceService service;
        return service;
    }

    static service::link::DebugIdleKeys debugIdleKeys(std::string_view id) {
        return { service::device::entities::debugLeaseKey(id), service::device::entities::debugWatchKey(id) };
    }

    // 续期设备调试空闲租约（调试事件流心跳）。
    template <typename Redis>
    static ruvia::task<void> touchDebug(const Redis& redis, std::string_view id) {
        co_await service::link::DebugIdle::touch(redis, debugIdleKeys(id));
    }

    // `onlyIds` re-reads just those devices through the same scoped query (live
    // updates), so rows keep exactly the snapshot row shape.
    template <typename Context>
    ruvia::task<DevicePageDataDto> list(Context& c, const std::vector<std::string>* onlyIds = nullptr) {
        DevicePageDataDto result{};
        const auto ids = onlyIds ? validIds(*onlyIds) : std::vector<std::string>{};
        if (onlyIds && ids.empty()) {
            result.template set<"list">(ruvia::boxed_array<DeviceItemDto>{}).template set<"total">(0);
            co_return result;
        }
        const auto actor = co_await DeviceAccessService::instance().actor(c, c.userId);
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("d");
        DeviceAccessService::addScopedDevicesCtes(queryBuilder, query, actor);
        selectItemColumns(queryBuilder, query);

        queryBuilder.from_cte("scoped_device").template join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">(), "l"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "d"))).owned())).template join<service::edge_node::entities::EdgeNodeEntity>(ruvia::db_join_type::left, "en", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">(), "en"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">(), "l"))).owned())).template join<service::device::entities::DeviceModelEntity>(ruvia::db_join_type::inner, "p", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"device_id">(), "p"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(kAccessRankColumn, "d"), ruvia::db_binary_operator::greater, db::integer(query, 0))).owned())).order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">(), "d"), ruvia::order_direction::asc, ruvia::db_nulls_order::last).add_order_by(sortOrderExpression(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "d"))).add_order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_at">(), "d")).add_order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d"));
        if (onlyIds) {
            restrictIds(query, query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d"), ids);
        }
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceItemDto> items{};
        std::map<std::string, DeviceItemDto*, std::less<>> itemsById;
        for (const auto& row : rows) {
            auto& item = items.emplace_back();
            fillItem(c, item, row, actor);
            itemsById.emplace(std::string(row[0].value().value_or(std::string_view{})), &item);
        }
        co_await fillLatest(c, itemsById);
        result.template set<"list">(std::move(items)).template set<"total">(static_cast<std::int64_t>(rows.size()));
        co_return result;
    }

    template <typename Context>
    ruvia::task<DeviceRealtimePageDto> realtime(Context& c, const std::vector<std::string>* onlyIds = nullptr) {
        DeviceRealtimePageDto result{};
        const auto ids = onlyIds ? validIds(*onlyIds) : std::vector<std::string>{};
        if (onlyIds && ids.empty()) {
            result.template set<"list">(ruvia::boxed_array<DeviceRealtimeDto>{}).template set<"total">(0);
            co_return result;
        }
        const auto actor = co_await DeviceAccessService::instance().actor(c, c.userId);
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("d");
        DeviceAccessService::addScopedDevicesCtes(queryBuilder, query, actor);
        const auto executionIsEdge = ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"execution">(), "l"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("edge"));

        queryBuilder.select({ { "id", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d")) }, { "protocol_params", db::jsonText(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "d"), "device_code") }, { "value2", DeviceAccessService::remoteControlEnabled(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "d")) }, { "value3", ruvia::db_expr::column(kAccessRankColumn, "d") }, { "edge_node_id", ruvia::db_expr::case_when({ { executionIsEdge, db::text(query, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">(), "l")) } }) }, { "endpoint", ruvia::db_expr::case_when({ { executionIsEdge, db::jsonText(query, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"endpoint">(), "l"), "transport") } }) } }).from_cte("scoped_device").template join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">(), "l"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "d"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(kAccessRankColumn, "d"), ruvia::db_binary_operator::greater, db::integer(query, 0))).owned())).order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d"));
        if (onlyIds) {
            restrictIds(query, query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d"), ids);
        }
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceRealtimeDto> items{};
        std::map<std::string, DeviceRealtimeDto*, std::less<>> itemsById;
        for (const auto& row : rows) {
            const auto capabilities = DeviceAccessService::capabilities(
                actor,
                DeviceAccessService::rank(row[3].value().value_or(std::string_view{})),
                row[2].value().value_or(std::string_view{}) == "t"
            );
            auto& item = items.emplace_back();
            item.template set<"id">(row[0].value().value_or(std::string_view{}))
                .template set<"deviceCode">(row[1].value().value_or(std::string_view{}))
                .template set<"connected">(false)
                .template set<"connectionState">("disconnected")
                .template set<"runtimeState">("offline")
                .template set<"elements">(ruvia::boxed_array<DeviceElementDto>{})
                .template set<"canEdit">(capabilities.canEdit)
                .template set<"canDelete">(capabilities.canDelete)
                .template set<"canShare">(capabilities.canShare)
                .template set<"canCommand">(capabilities.canCommand)
                .template set<"accessLevel">(capabilities.accessLevel);
            if (row[4].value().has_value()) {
                item.template set<"edgeNodeId">(row[4].value().value_or(std::string_view{}));
            }
            if (row[5].value().has_value()) {
                item.template set<"edgeTransport">(row[5].value().value_or(std::string_view{}));
            }
            itemsById.emplace(std::string(row[0].value().value_or(std::string_view{})), &item);
        }
        co_await fillLatest(c, itemsById);
        result.template set<"list">(std::move(items)).template set<"total">(static_cast<std::int64_t>(rows.size()));
        co_return result;
    }

    // Devices whose list/realtime rows show data of the given links, protocol
    // configurations, edge nodes or groups (including descendants of a group:
    // shared access inherits down the tree). Visibility is checked afterwards
    // by the scoped list query.
    template <typename Context>
    ruvia::task<std::vector<std::string>> devicesReferencing(Context& c, const std::vector<std::string>& linkIds, const std::vector<std::string>& protocolConfigIds, const std::vector<std::string>& edgeNodeIds, const std::vector<std::string>& groupIds) {
        using Device = service::device::entities::DeviceEntity;
        using Group = service::device::entities::DeviceGroupEntity;
        const auto links = validIds(linkIds);
        const auto protocols = validIds(protocolConfigIds);
        const auto nodes = validIds(edgeNodeIds);
        const auto groups = validIds(groupIds);
        std::vector<std::string> result;
        if (links.empty() && protocols.empty() && nodes.empty() && groups.empty()) {
            co_return result;
        }
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<Device>().query_builder("d");
        std::vector<ruvia::db_expr> conditions;
        if (!links.empty()) {
            conditions.push_back(ruvia::db_expr::binary(ruvia::db_expr::column(Device::column_name<"link_id">(), "d"), ruvia::db_binary_operator::in, uuidList(query, links)));
        }
        if (!protocols.empty()) {
            conditions.push_back(ruvia::db_expr::binary(ruvia::db_expr::column(Device::column_name<"protocol_config_id">(), "d"), ruvia::db_binary_operator::in, uuidList(query, protocols)));
        }
        if (!nodes.empty()) {
            conditions.push_back(ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">(), "l"), ruvia::db_binary_operator::in, uuidList(query, nodes)));
        }
        if (!groups.empty()) {
            ruvia::db_query roots;
            roots.select(ruvia::db_expr(ruvia::db_expr::column(Group::column_name<"id">(), "root")))
                .from(Group::table_name(), "root")
                .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(Group::column_name<"id">(), "root"), ruvia::db_binary_operator::in, uuidList(roots, groups))).owned()));
            ruvia::db_query children;
            children.select(ruvia::db_expr(ruvia::db_expr::column(Group::column_name<"id">(), "child")))
                .from(Group::table_name(), "child")
                .join(ruvia::db_join_type::inner, "changed_group", ruvia::db_expr::binary(ruvia::db_expr::column("id", "parent"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(Group::column_name<"parent_id">(), "child")), "parent");
            roots.combine(ruvia::db_set_operation::union_, children);

            const std::array<ruvia::borrowed_text, 1> sourceColumns5{ { "id" } };
            queryBuilder.with("changed_group", roots, { .recursive_ = true, .columns_ = sourceColumns5 });
            ruvia::db_query subtree;
            subtree.select(ruvia::db_expr(ruvia::db_expr::column("id"))).from("changed_group");
            conditions.push_back(ruvia::db_expr::binary(ruvia::db_expr::column(Device::column_name<"group_id">(), "d"), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(subtree)));
        }
        auto matches = conditions.front();
        for (std::size_t index = 1; index < conditions.size(); ++index) {
            matches = ruvia::db_expr::binary(matches, ruvia::db_binary_operator::or_, conditions[index]);
        }
        queryBuilder.select({ { "id", db::text(query, ruvia::db_expr::column(Device::column_name<"id">(), "d")) } }).template join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">(), "l"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(Device::column_name<"link_id">(), "d"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(Device::column_name<"deleted_at">(), "d")), matches)).owned()));
        const auto rows = co_await queryBuilder.get_raw_many();
        result.reserve(rows.size());
        for (const auto& row : rows) {
            result.emplace_back(row[0].value().value_or(std::string_view{}));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<DeviceItemDto> detail(Context& c, std::string_view id) {
        const auto actor = co_await DeviceAccessService::instance().actor(c, c.userId);
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("d");
        DeviceAccessService::addScopedDevicesCtes(queryBuilder, query, actor);
        selectItemColumns(queryBuilder, query);

        queryBuilder.from_cte("scoped_device").template join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">(), "l"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "d"))).owned())).template join<service::edge_node::entities::EdgeNodeEntity>(ruvia::db_join_type::left, "en", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">(), "en"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">(), "l"))).owned())).template join<service::device::entities::DeviceModelEntity>(ruvia::db_join_type::inner, "p", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"device_id">(), "p"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d"), ruvia::db_binary_operator::equal, db::uuid(query, id)), ruvia::db_expr::binary(ruvia::db_expr::column(kAccessRankColumn, "d"), ruvia::db_binary_operator::greater, db::integer(query, 0)))).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        DeviceItemDto item{};
        fillItem(c, item, rows.front(), actor);
        DeviceItems itemById{ { std::string(id), &item } };
        if (auto io = co_await loadExternalIo(c, c.db(), id)) {
            item.template set<"externalIo">(std::move(*io));
        }
        co_await fillLatest(c, itemById);
        co_await deviceCommandPort(c).fillOperations(c, itemById, id);
        co_return item;
    }

    template <typename Context>
    ruvia::task<std::string> history(Context& c, std::string_view id, const DeviceHistoryQuery& body) {
        const auto& requestedPage = body.template get<"page">();
        const auto& requestedPageSize = body.template get<"pageSize">();
        if (static_cast<bool>(requestedPage) != static_cast<bool>(requestedPageSize)) {
            service::common::fail(service::common::kValidationErrorCode, "page 与 pageSize 须同时传入；同时省略时按时间范围返回全部记录", 400);
        }
        (void)co_await DeviceAccessService::instance().require(c, id, DeviceAccessLevel::view, c.userId);
        const auto start = body.template get<"startTime">().view();
        const auto end = body.template get<"endTime">().view();
        const auto page = requestedPage ? std::optional<HistoryPage>(HistoryPage{ .page = static_cast<std::int64_t>(*requestedPage), .pageSize = static_cast<std::int64_t>(*requestedPageSize) })
                                        : std::nullopt;

        std::string payload{ "{\"list\":[],\"total\":0}" };
        std::int64_t total = 0;
        try {
            const auto rows = co_await historyQuery(c.db(), id, start, end, page).get_raw_many();
            if (!rows.empty()) {
                payload = std::string{ rows.front()[0].value().value_or(std::string_view{}) };
                total = toInt(rows.front()[1].value().value_or(std::string_view{}));
            }
        } catch (const std::exception&) {
            service::common::fail(18002, "时间范围格式错误", 400);
        }
        if (!page && total > kHistoryRangeRecordLimit) {
            service::common::fail(18002, "所选时间范围内历史记录超过 " + std::to_string(kHistoryRangeRecordLimit) + " 条，请缩小时间范围", 400);
        }
        co_return payload;
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceOptionDto>> options(Context& c) {
        const auto actor = co_await DeviceAccessService::instance().actor(c, c.userId);
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
        DeviceAccessService::addScopedDevicesCtes(queryBuilder, query, actor);

        queryBuilder.select({ { "id", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">())) }, { "name", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()) }, { "protocol_params", db::jsonText(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">()), "device_code") }, { "value3", DeviceAccessService::remoteControlEnabled(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">())) }, { "value4", ruvia::db_expr::column(kAccessRankColumn) } }).from_cte("scoped_device").where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(kAccessRankColumn), ruvia::db_binary_operator::greater, db::integer(query, 0)), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"status">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled")))).owned())).order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()));
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceOptionDto> result{};
        for (const auto& row : rows) {
            const auto capabilities = DeviceAccessService::capabilities(
                actor,
                DeviceAccessService::rank(row[4].value().value_or(std::string_view{})),
                row[3].value().value_or(std::string_view{}) == "t"
            );
            auto& item = result.emplace_back();
            item.template set<"id">(row[0].value().value_or(std::string_view{}))
                .template set<"name">(row[1].value().value_or(std::string_view{}))
                .template set<"deviceCode">(row[2].value().value_or(std::string_view{}))
                .template set<"canEdit">(capabilities.canEdit)
                .template set<"canDelete">(capabilities.canDelete)
                .template set<"canShare">(capabilities.canShare)
                .template set<"canCommand">(capabilities.canCommand)
                .template set<"accessLevel">(capabilities.accessLevel);
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> create(Context& c, const CreateDeviceBody& input) {
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kAcquisitionConfiguration);
        const auto& body = input;
        std::string resolvedLinkId = str(body.template get<"linkId">());
        if (body.template get<"edgeConnection">()) {
            if (!resolvedLinkId.empty()) {
                service::common::fail(18002, "本地链路和边缘连接不能同时配置", 400);
            }
            const auto endpointId = co_await service::link::LinkService::instance().configureDeviceEndpoint(c, transaction, *body.template get<"edgeConnection">());
            resolvedLinkId = endpointId;
        }

        co_await validate(c, transaction, resolvedLinkId, body, true);
        co_await ensureUnique(c, transaction, resolvedLinkId, body, std::nullopt);
        co_await validateRuntimeIdentity(c, transaction, resolvedLinkId, body, std::nullopt);
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const std::string name(body.template get<"name">().view());
        const std::string deviceCode(body.template get<"deviceCode">().view());
        const std::string linkId = resolvedLinkId;
        ruvia::db_query channelQuery;
        auto channelQueryBuilder = transaction.template repository<service::link::entities::LinkEntity>().query_builder();
        channelQueryBuilder.select({ { "edge_node_id", ruvia::db_expr::coalesce({ db::text(channelQuery, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">())), ruvia::db_expr::value("") }) }, { "protocol", service::link::entities::LinkEntity::column<"protocol">().to_expr() } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(channelQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(channelQuery, linkId)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"deleted_at">())))).owned()));
        const auto channel = co_await channelQueryBuilder.get_raw_many();
        if (channel.empty()) {
            service::common::fail(18003, "通道不存在", 400);
        }
        const std::string edgeNodeId(channel.front()[0].value().value_or(""));
        const std::string targetId = str(body.template get<"targetId">());
        const std::string protocolConfigId(body.template get<"protocolConfigId">().view());
        const std::string groupId = str(body.template get<"groupId">());
        const std::string status = body.template get<"status">() ? std::string(body.template get<"status">()->view()) : "enabled";
        const std::int64_t onlineTimeout =
            body.template get<"onlineTimeout">() ? static_cast<std::int64_t>(*body.template get<"onlineTimeout">()) : 300;
        const std::string remoteControl =
            (!body.template get<"remoteControl">() || *body.template get<"remoteControl">()) ? "true" : "false";
        const std::string modbusMode = str(body.template get<"modbusMode">());
        const std::string slaveId =
            body.template get<"slaveId">() ? std::to_string(static_cast<std::int64_t>(*body.template get<"slaveId">())) : "";
        const std::string timezone = (body.template get<"timezone">() && !body.template get<"timezone">()->view().empty())
            ? std::string(body.template get<"timezone">()->view())
            : std::string(service::message::device::kDefaultTimezone);
        const std::string heartbeat = packetJson(body.template get<"heartbeat">());
        const std::string registration =
            edgeNodeId.empty() ? packetJson(body.template get<"registration">()) : R"({"mode":"OFF"})";
        const std::string remark = str(body.template get<"remark">());

        ruvia::db_query insert;
        const auto jsonb = [&](std::string_view value) {
            return ruvia::db_expr(ruvia::db_expr::value(value)).cast(ruvia::db_data_type::jsonb);
        };
        const auto emptyPacket = jsonb(R"({"mode":"OFF"})");
        auto protocolParams = ruvia::db_expr::call("jsonb_strip_nulls", { ruvia::db_expr::call("jsonb_build_object", { db::text(insert, "device_code"), db::text(insert, ruvia::db_expr::value(deviceCode)), db::text(insert, "target_id"), ruvia::db_expr::null_if(db::text(insert, ruvia::db_expr::value(targetId)), ruvia::db_expr::value("")), db::text(insert, "online_timeout"), ruvia::db_expr(ruvia::db_expr::value(onlineTimeout)).cast(ruvia::db_data_type::integer), db::text(insert, "remote_control"), ruvia::db_expr(ruvia::db_expr::value(remoteControl == "true")).cast(ruvia::db_data_type::boolean), db::text(insert, "modbus_mode"), ruvia::db_expr::null_if(db::text(insert, ruvia::db_expr::value(modbusMode)), ruvia::db_expr::value("")), db::text(insert, "slave_id"), ruvia::db_expr(ruvia::db_expr::null_if(db::text(insert, ruvia::db_expr::value(slaveId)), ruvia::db_expr::value(""))).cast(ruvia::db_data_type::integer), db::text(insert, "timezone"), db::text(insert, ruvia::db_expr::value(timezone)), db::text(insert, "heartbeat"), ruvia::db_expr::coalesce({ ruvia::db_expr(ruvia::db_expr::null_if(db::text(insert, ruvia::db_expr::value(heartbeat)), ruvia::db_expr::value(""))).cast(ruvia::db_data_type::jsonb), emptyPacket }), db::text(insert, "registration"), ruvia::db_expr::coalesce({ ruvia::db_expr(ruvia::db_expr::null_if(db::text(insert, ruvia::db_expr::value(registration)), ruvia::db_expr::value(""))).cast(ruvia::db_data_type::jsonb), emptyPacket }) }) });
        protocolParams = ruvia::db_expr::binary(protocolParams, ruvia::db_binary_operator::json_concat, ruvia::db_expr::call("jsonb_build_object", { db::text(insert, "parameters"), jsonb(body.template get<"parameters">() ? body.template get<"parameters">()->view() : "{}") }));
        if (body.template get<"sortOrder">()) {
            protocolParams = ruvia::db_expr::binary(protocolParams, ruvia::db_binary_operator::json_concat, ruvia::db_expr::call("jsonb_build_object", { db::text(insert, "sort_order"), ruvia::db_expr(ruvia::db_expr::value(static_cast<std::int64_t>(*body.template get<"sortOrder">()))).cast(ruvia::db_data_type::integer) }));
        }
        const std::array<std::string_view, 9> insertColumns{ service::device::entities::DeviceEntity::column_name<"id">(), service::device::entities::DeviceEntity::column_name<"name">(), service::device::entities::DeviceEntity::column_name<"link_id">(), service::device::entities::DeviceEntity::column_name<"protocol_config_id">(), service::device::entities::DeviceEntity::column_name<"group_id">(), service::device::entities::DeviceEntity::column_name<"status">(), service::device::entities::DeviceEntity::column_name<"protocol_params">(), service::device::entities::DeviceEntity::column_name<"remark">(), service::device::entities::DeviceEntity::column_name<"created_by">() };
        auto insertBuilder = transaction.template repository<service::device::entities::DeviceEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ db::uuid(insert, id), ruvia::db_expr::value(name), db::uuid(insert, linkId), db::uuid(insert, protocolConfigId), db::nullableUuid(insert, groupId), ruvia::db_expr::value(status), protocolParams, ruvia::db_expr::null_if(db::text(insert, ruvia::db_expr::value(remark)), ruvia::db_expr::value("")), db::uuid(insert, c.userId) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
        if (channel.front()[1].value().value_or("") == "ExternalIO") {
            DeviceExternalIoBody io{};
            io.set<"protocolConfigId">(protocolConfigId);
            validateStandaloneIo(body, protocolConfigId);
            co_await saveExternalIo(c, transaction, id, linkId, protocolConfigId, io);
        } else if (body.template get<"externalIo">()) {
            co_await saveExternalIo(c, transaction, id, linkId, protocolConfigId, *body.template get<"externalIo">());
        }
        co_await requireEdgeDerivedFunctions(transaction, id);
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "created", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
        try {
            (void)co_await service::utils::callRpc(c, "telemetry", "initialize", service::message::rpc::encodeLinePair(id, deviceCode));
        } catch (...) {
            // PostgreSQL is authoritative; startup hydration or the first report repairs Redis.
        }
        if (!edgeNodeId.empty()) {
            (void)co_await service::edge_node::EdgeService::queueSnapshot(c, edgeNodeId, c.userId);
        }
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceDebugAcquisitionDto>> debugPackets(Context& c, std::string_view id) {
        (void)co_await DeviceAccessService::instance().require(c, id, DeviceAccessLevel::owner, c.userId);
        co_await touchDebug(c.redis(), id);
        co_return co_await service::link::LinkService::readDebugPackets<DeviceDebugAcquisitionDto, DeviceDebugPacketDto>(
            c,
            service::message::packet_log::deviceIndexKey(id)
        );
    }

    template <typename Context>
    ruvia::task<void> setDebug(Context& c, std::string_view id, bool enabled) {
        (void)co_await DeviceAccessService::instance().require(c, id, DeviceAccessLevel::owner, c.userId);
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kAcquisitionConfiguration);
        ruvia::db_query query;
        auto queryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().update_builder();
        queryBuilder.set({ service::device::entities::DeviceEntity::column_name<"debug_enabled">(), ruvia::db_expr::value(enabled) }).set({ service::device::entities::DeviceEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr((service::device::entities::DeviceEntity::column<"id">() == id && service::device::entities::DeviceEntity::column<"deleted_at">().is_null()).expression(query)).owned()));
        (void)co_await queryBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
        if (enabled) {
            co_await touchDebug(c.redis(), id);
            service::link::DebugIdle::watch(
                c.template worker_state<ruvia::web_worker_ref>(),
                debugIdleKeys(id),
                std::string(id),
                [](ruvia::web_worker_context& ctx, std::string_view deviceId) -> ruvia::task<void> {
                    co_await DeviceService::instance().disableExpiredDebug(ctx, deviceId);
                }
            );
        } else {
            co_await service::link::DebugIdle::clear(c.redis(), debugIdleKeys(id));
        }
        const auto device = co_await detail(c, id);
        if (device.template get<"edgeNodeId">() && !device.template get<"edgeNodeId">()->view().empty()) {
            (void)co_await service::edge_node::EdgeService::queueSnapshot(c, device.template get<"edgeNodeId">()->view(), c.userId);
        }
    }

    template <typename Context>
    ruvia::task<void> reorder(Context& c, const ReorderDevicesBody& body) {
        std::vector<std::string> ids;
        std::set<std::string, std::less<>> seen;
        ids.reserve(body.template get<"deviceIds">().size());
        for (const auto& entry : body.template get<"deviceIds">()) {
            const auto id = entry.view();
            if (!service::common::isUuid(id) || !seen.emplace(id).second) {
                service::common::fail(18002, "设备排序列表包含无效或重复的设备 ID", 400);
            }
            ids.emplace_back(id);
        }
        for (const auto& id : ids) {
            (void)co_await DeviceAccessService::instance().require(c, id, DeviceAccessLevel::owner, c.userId);
        }
        auto transaction = co_await c.db().begin_transaction();
        if (body.template is_present<"groupId">() && body.template get<"groupId">() &&
            !body.template get<"groupId">()->view().empty()) {
            ruvia::db_query groupQuery;
            auto groupBuilder = transaction.template repository<service::device::entities::DeviceGroupEntity>().query_builder();
            groupBuilder.select({ { "value0", db::integer(groupQuery, 1) } })
                .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(groupQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(groupQuery, body.template get<"groupId">()->view())), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">())))).owned()));
            if ((co_await groupBuilder.get_raw_many()).empty()) {
                service::common::fail(18003, "设备分组不存在", 400);
            }
        }
        const bool updateGroup = body.template is_present<"groupId">();
        const std::string_view groupId =
            (updateGroup && body.template get<"groupId">()) ? body.template get<"groupId">()->view() : std::string_view{};
        for (std::size_t index = 0; index < ids.size(); ++index) {
            ruvia::db_query update;
            auto updateBuilder = transaction.template repository<service::device::entities::DeviceEntity>().update_builder();
            const auto params = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">());
            const auto path = ruvia::db_expr(ruvia::db_expr::array({ db::text(update, "sort_order") })).cast(ruvia::db_type_definition{ .data_type_ = ruvia::db_data_type::text, .array_ = true });
            const auto nextParams = ruvia::db_expr::call("jsonb_set", { params, path, ruvia::db_expr::call("to_jsonb", { ruvia::db_expr(ruvia::db_expr::value(static_cast<std::int64_t>(index))).cast(ruvia::db_data_type::big_int) }), db::boolean(update, true) });
            updateBuilder.set({ service::device::entities::DeviceEntity::column_name<"protocol_params">(), nextParams })
                .set({ service::device::entities::DeviceEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") });
            if (updateGroup) {
                updateBuilder.set({ service::device::entities::DeviceEntity::column_name<"group_id">(), db::nullableUuid(update, groupId) });
            }
            updateBuilder.where(ruvia::db_predicate(ruvia::db_expr(db::andAll(update, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(update, ids[index])), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">())))).owned()));
            (void)co_await updateBuilder.execute();
        }
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<void> disableExpiredDebug(Context& c, std::string_view id) {
        if (co_await service::link::DebugIdle::leased(c.redis(), debugIdleKeys(id))) {
            co_return;
        }
        ruvia::db_query lookup;
        auto lookupBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("d");
        lookupBuilder.select({ { "debug_enabled", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"debug_enabled">(), "d") }, { "created_by", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_by">(), "d") }, { "edge_node_id", ruvia::db_expr::coalesce({ ruvia::db_expr(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">(), "l")).cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) } }).template join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">(), "l"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "d"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(lookup, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d"), ruvia::db_binary_operator::equal, db::uuid(lookup, id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "d")))).owned()));
        const auto rows = co_await lookupBuilder.get_raw_many();
        if (rows.empty() || rows.front()[0].value().value_or("") != "t") {
            co_return;
        }
        const auto actor = std::string(rows.front()[1].value().value_or(""));
        const auto edgeNodeId = std::string(rows.front()[2].value().value_or(""));
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kAcquisitionConfiguration);
        ruvia::db_query query;
        auto queryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().update_builder();
        queryBuilder.set({ service::device::entities::DeviceEntity::column_name<"debug_enabled">(), ruvia::db_expr::value(false) }).set({ service::device::entities::DeviceEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr((service::device::entities::DeviceEntity::column<"id">() == id && service::device::entities::DeviceEntity::column<"deleted_at">().is_null()).expression(query)).owned()));
        (void)co_await queryBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        co_await transaction.commit();
        if (!edgeNodeId.empty() && service::common::isUuid(actor)) {
            (void)co_await service::edge_node::EdgeService::queueSnapshot(c, edgeNodeId, actor);
        }
    }

    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const UpdateDeviceBody& input) {
        const auto& body = input;
        std::string resolvedLinkId = str(body.template get<"linkId">());
        (void)co_await DeviceAccessService::instance().require(c, id, DeviceAccessLevel::owner, c.userId);
        ruvia::db_query currentQuery;
        auto currentQueryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("d");
        currentQueryBuilder.select({ { "link_id", db::text(currentQuery, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "d")) }, { "edge_node_id", ruvia::db_expr::coalesce({ db::text(currentQuery, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">(), "l")), ruvia::db_expr::value("") }) }, { "protocol_config_id", db::text(currentQuery, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_config_id">(), "d")) }, { "protocol_params", db::jsonText(currentQuery, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "d"), "device_code") }, { "execution", ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"execution">(), "l") }, { "status", db::text(currentQuery, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"status">(), "d")) } }).template join<service::link::entities::LinkEntity>(ruvia::db_join_type::inner, "l", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">(), "l"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "d"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(currentQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d"), ruvia::db_binary_operator::equal, db::uuid(currentQuery, id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "d")))).owned()));
        const auto rows = co_await currentQueryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kAcquisitionConfiguration);
        co_await lockConnectionNodes(c, transaction, rows.front()[1].value().value_or(""), body.template get<"edgeConnection">() ? str(body.template get<"edgeConnection">()->template get<"edgeNodeId">()) : std::string{});
        if (body.template get<"edgeConnection">()) {
            if (!resolvedLinkId.empty()) {
                service::common::fail(18002, "本地链路和边缘连接不能同时配置", 400);
            }
            const auto endpointId = co_await service::link::LinkService::instance().configureDeviceEndpoint(c, transaction, *body.template get<"edgeConnection">(), id);
            resolvedLinkId = endpointId;
        }
        const std::string validationLink = resolvedLinkId.empty() ? std::string(rows.front()[0].value().value_or("")) : resolvedLinkId;
        co_await validate(c, transaction, validationLink, body, false, rows.front()[2].value().value_or(""));

        const auto& current = rows.front();
        const std::string currentLinkId(
            current[0].value().value_or(std::string_view{})
        );
        const std::string currentEdgeNodeId(
            current[1].value().value_or(std::string_view{})
        );
        const std::string currentProtocolConfigId(
            current[2].value().value_or(std::string_view{})
        );
        const std::string currentExecution(
            current[4].value().value_or(std::string_view{})
        );
        const std::string requestedLinkId = resolvedLinkId;
        const std::string targetLinkId = requestedLinkId.empty() ? currentLinkId : requestedLinkId;
        const std::string targetProtocolConfigId = body.template get<"protocolConfigId">() ? str(body.template get<"protocolConfigId">()) : currentProtocolConfigId;
        ruvia::db_query targetQuery;
        auto targetQueryBuilder = transaction.template repository<service::link::entities::LinkEntity>().query_builder("l");
        targetQueryBuilder.select({ { "edge_node_id", ruvia::db_expr::coalesce({ db::text(targetQuery, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">(), "l")), ruvia::db_expr::value("") }) }, { "protocol", service::link::entities::LinkEntity::column<"protocol">().with_alias("l").to_expr() } }).template join<service::protocol::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "p", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"protocol">(), "p"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"protocol">(), "l"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(targetQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">(), "l"), ruvia::db_binary_operator::equal, db::uuid(targetQuery, targetLinkId)), ruvia::db_expr::binary(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"id">(), "p"), ruvia::db_binary_operator::equal, db::uuid(targetQuery, targetProtocolConfigId)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"deleted_at">(), "l")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"deleted_at">(), "p")))).owned()));
        const auto target = co_await targetQueryBuilder.get_raw_many();
        if (target.empty()) {
            service::common::fail(18003, "通道或设备类型不存在，或协议不一致", 400);
        }
        const std::string targetEdgeNodeId(target.front()[0].value().value_or(""));
        const bool targetEdge = !targetEdgeNodeId.empty();
        const bool connectionChanged = targetLinkId != currentLinkId || targetProtocolConfigId != currentProtocolConfigId;
        auto externalIo = co_await loadExternalIo(c, transaction, id);
        const DeviceExternalIoBody* ioConfiguration = externalIo ? &*externalIo : nullptr;
        const bool standaloneIo = target.front()[1].value().value_or("") == "ExternalIO";
        DeviceExternalIoBody standaloneConfiguration{};
        if (standaloneIo) {
            validateStandaloneIo(body, targetProtocolConfigId);
            standaloneConfiguration.set<"protocolConfigId">(targetProtocolConfigId);
            ioConfiguration = &standaloneConfiguration;
        } else if (body.template is_present<"externalIo">()) {
            ioConfiguration = body.template get<"externalIo">() ? &*body.template get<"externalIo">() : nullptr;
        }
        const bool ioChanged = connectionChanged || body.template is_present<"externalIo">() || (standaloneIo && !externalIo);
        if (ioChanged && externalIo) {
            co_await clearExternalIo(c, transaction, id);
        }
        co_await ensureUnique(c, transaction, resolvedLinkId, body, std::string(id));
        co_await validateRuntimeIdentity(c, transaction, resolvedLinkId, body, std::string(id));

        ruvia::db_query update;
        auto updateBuilder = transaction.template repository<service::device::entities::DeviceEntity>().update_builder();

        bool changed = false;
        const auto assign = [&](std::string_view column, const ruvia::db_expr& value) {
            updateBuilder.set({ column, value });
            changed = true;
        };
        if (body.template get<"name">()) {
            assign("name", ruvia::db_expr::value(body.template get<"name">()->view()));
        }
        if (targetLinkId != currentLinkId) {
            assign("link_id", db::uuid(update, targetLinkId));
        }
        if (body.template get<"protocolConfigId">()) {
            assign("protocol_config_id", db::uuid(update, targetProtocolConfigId));
        }
        if (body.template get<"groupId">()) {
            assign("group_id", db::nullableUuid(update, body.template get<"groupId">()->view()));
        }
        if (body.template get<"status">()) {
            assign("status", ruvia::db_expr::value(body.template get<"status">()->view()));
        }
        auto protocolParams = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">());
        const auto jsonPath = [&](std::string_view key) {
            return ruvia::db_expr(ruvia::db_expr::array({ db::text(update, key) })).cast(ruvia::db_type_definition{ .data_type_ = ruvia::db_data_type::text, .array_ = true });
        };
        const auto jsonValue = [&](std::string_view key, const ruvia::db_expr& value) {
            protocolParams = ruvia::db_expr::call("jsonb_set", { protocolParams, jsonPath(key), ruvia::db_expr::call("to_jsonb", { value }), db::boolean(update, true) });
            changed = true;
        };
        const auto jsonDocument = [&](std::string_view key, std::string_view value) {
            protocolParams = ruvia::db_expr::call("jsonb_set", { protocolParams, jsonPath(key), ruvia::db_expr(ruvia::db_expr::value(value)).cast(ruvia::db_data_type::jsonb), db::boolean(update, true) });
            changed = true;
        };
        if (body.template get<"parameters">()) {
            jsonDocument("parameters", body.template get<"parameters">()->view());
        }
        if (body.template get<"deviceCode">()) {
            jsonValue("device_code", db::text(update, ruvia::db_expr::value(body.template get<"deviceCode">()->view())));
        }
        if (body.template get<"targetId">()) {
            jsonValue("target_id", db::text(update, ruvia::db_expr::value(body.template get<"targetId">()->view())));
        } else if (connectionChanged) {
            protocolParams = ruvia::db_expr::binary(protocolParams, ruvia::db_binary_operator::json_delete, db::text(update, "target_id")),
            changed = true;
        }
        if (body.template get<"onlineTimeout">()) {
            jsonValue("online_timeout", ruvia::db_expr(ruvia::db_expr::value(static_cast<std::int64_t>(*body.template get<"onlineTimeout">()))).cast(ruvia::db_data_type::big_int));
        }
        if (body.template get<"remoteControl">()) {
            jsonValue("remote_control", ruvia::db_expr(ruvia::db_expr::value(static_cast<bool>(*body.template get<"remoteControl">()))).cast(ruvia::db_data_type::boolean));
        }
        if (body.template get<"modbusMode">()) {
            jsonValue("modbus_mode", db::text(update, ruvia::db_expr::value(body.template get<"modbusMode">()->view())));
        }
        if (body.template get<"slaveId">()) {
            jsonValue("slave_id", ruvia::db_expr(ruvia::db_expr::value(static_cast<std::int64_t>(*body.template get<"slaveId">()))).cast(ruvia::db_data_type::big_int));
        }
        if (body.template get<"timezone">()) {
            jsonValue("timezone", db::text(update, ruvia::db_expr::value(body.template get<"timezone">()->view())));
        }
        if (body.template get<"sortOrder">()) {
            jsonValue("sort_order", ruvia::db_expr(ruvia::db_expr::value(static_cast<std::int64_t>(*body.template get<"sortOrder">()))).cast(ruvia::db_data_type::big_int));
        }
        std::string heartbeat;
        if (body.template get<"heartbeat">()) {
            heartbeat = packetJson(body.template get<"heartbeat">());
            jsonDocument("heartbeat", heartbeat);
        }
        std::string registration;
        if (targetEdge) {
            registration = R"({"mode":"OFF"})";
            jsonDocument("registration", registration);
        } else if (body.template get<"registration">()) {
            registration = packetJson(body.template get<"registration">());
            jsonDocument("registration", registration);
        }
        if (changed) {
            assign("protocol_params", protocolParams);
        }
        if (body.template get<"remark">()) {
            assign("remark", ruvia::db_expr::null_if(db::text(update, ruvia::db_expr::value(body.template get<"remark">()->view())), ruvia::db_expr::value("")));
        }

        {
            if (changed) {
                assign("updated_at", ruvia::db_expr::call("now"));
            }
            if (changed) {
                updateBuilder.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(update, id))).owned()));
            }
            if (changed) {
                (void)co_await updateBuilder.execute();
            }
            if (ioConfiguration && ioChanged) {
                co_await saveExternalIo(c, transaction, id, targetLinkId, targetProtocolConfigId, *ioConfiguration);
            }
            if (ioChanged) {
                co_await requireEdgeDerivedFunctions(transaction, id);
            }
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
            if (connectionChanged && currentExecution == "edge") {
                co_await service::link::LinkService::instance().retireUnusedDeviceEndpoint(c, transaction, currentLinkId);
            }
            co_await transaction.commit();
        }
        try {
            (void)co_await service::utils::callRpc(c, "telemetry", "project-device", std::string(id));
        } catch (...) {
            // PostgreSQL remains authoritative; startup hydration repairs Redis read models.
        }
        if (!currentEdgeNodeId.empty()) {
            (void)co_await service::edge_node::EdgeService::queueSnapshot(
                c,
                currentEdgeNodeId,
                c.userId
            );
        }
        if (!targetEdgeNodeId.empty() && targetEdgeNodeId != currentEdgeNodeId) {
            (void)co_await service::edge_node::EdgeService::queueSnapshot(
                c,
                targetEdgeNodeId,
                c.userId
            );
        }
    }

    template <typename Context>
    ruvia::task<void> remove(Context& c, std::string_view id) {
        (void)co_await DeviceAccessService::instance().require(c, id, DeviceAccessLevel::owner, c.userId);
        ruvia::db_query currentQuery;
        auto currentQueryBuilder = c.db().template repository<service::device::entities::DeviceEntity>().query_builder("d");
        currentQueryBuilder.select({ { "protocol_params", db::jsonText(currentQuery, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "d"), "device_code") }, { "edge_node_id", ruvia::db_expr::coalesce({ db::text(currentQuery, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">(), "l")), ruvia::db_expr::value("") }) }, { "link_id", db::text(currentQuery, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "d")) }, { "execution", ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"execution">(), "l") } }).template join<service::link::entities::LinkEntity>(ruvia::db_join_type::inner, "l", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">(), "l"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "d"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(currentQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d"), ruvia::db_binary_operator::equal, db::uuid(currentQuery, id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "d")))).owned()));
        const auto rows = co_await currentQueryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kAcquisitionConfiguration);
        co_await lockConnectionNodes(c, transaction, rows.front()[1].value().value_or(""), {});
        ruvia::db_query removeQuery;
        auto removeQueryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().update_builder();
        removeQueryBuilder.set({ service::device::entities::DeviceEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ service::device::entities::DeviceEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(removeQuery, id))).owned()));
        (void)co_await removeQueryBuilder.execute();
        co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        if (!rows.front()[1].value().value_or("").empty()) {
            co_await service::link::LinkService::instance().retireUnusedDeviceEndpoint(c, transaction, rows.front()[2].value().value_or(""));
        }
        co_await transaction.commit();
        try {
            (void)co_await service::utils::callRpc(c, "telemetry", "erase-device", std::string(id));
        } catch (...) {
            // The next startup hydration removes stale Redis state for deleted devices.
        }
        if (!rows.front()[1].value().value_or(std::string_view{}).empty()) {
            (void)co_await service::edge_node::EdgeService::queueSnapshot(
                c,
                rows.front()[1].value().value_or(std::string_view{}),
                c.userId
            );
        }
    }

    // ===== 设备分组（合并入同一 DeviceService 类）=====

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceGroupItemDto>> listGroups(Context& c) {
        const auto actor = co_await DeviceAccessService::instance().actor(c, c.userId);
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceGroupEntity>().query_builder("g");
        DeviceAccessService::addVisibleGroupsCtes(queryBuilder, query, actor);
        ruvia::db_query visible;
        visible.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()))).from("visible_group");
        ruvia::db_query count;
        count.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() })))
            .from("scoped_device", "scoped")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(count, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">(), "scoped"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "g")), ruvia::db_expr::binary(ruvia::db_expr::column(kAccessRankColumn, "scoped"), ruvia::db_binary_operator::greater, db::integer(count, 0)))).owned()));

        queryBuilder.select({ { "id", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "g")) }, { "name", ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"name">(), "g") }, { "parent_id", ruvia::db_expr::coalesce({ db::text(query, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"parent_id">(), "g")), ruvia::db_expr::value("") }) }, { "status", ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"status">(), "g") }, { "sort_order", ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"sort_order">(), "g") }, { "remark", ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"remark">(), "g"), ruvia::db_expr::value("") }) }, { "value6", ruvia::db_expr::subquery(count) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_at">(), "g") }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"updated_at">(), "g") }) }, { "created_by", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_by">(), "g")) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">(), "g")), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "g"), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(visible)))).owned())).order_by(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"sort_order">(), "g")).add_order_by(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "g"));
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceGroupItemDto> result{};
        for (const auto& row : rows) {
            fillGroup(result.emplace_back(), row, actor);
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> createGroup(Context& c, const CreateDeviceGroupBody& body) {
        co_await validateParent(c, body, std::nullopt);
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const std::string name(body.template get<"name">().view());
        const std::string parentId = body.template get<"parentId">() ? std::string(body.template get<"parentId">()->view()) : "";
        const std::string status = body.template get<"status">() ? std::string(body.template get<"status">()->view()) : "enabled";
        const std::int64_t sortOrder =
            body.template get<"sortOrder">() ? static_cast<std::int64_t>(*body.template get<"sortOrder">()) : 0;
        const std::string remark = body.template get<"remark">() ? std::string(body.template get<"remark">()->view()) : "";
        ruvia::db_query insert;
        const std::array<std::string_view, 7> insertColumns{ service::device::entities::DeviceGroupEntity::column_name<"id">(), service::device::entities::DeviceGroupEntity::column_name<"name">(), service::device::entities::DeviceGroupEntity::column_name<"parent_id">(), service::device::entities::DeviceGroupEntity::column_name<"status">(), service::device::entities::DeviceGroupEntity::column_name<"sort_order">(), service::device::entities::DeviceGroupEntity::column_name<"remark">(), service::device::entities::DeviceGroupEntity::column_name<"created_by">() };
        auto insertBuilder = c.db().template repository<service::device::entities::DeviceGroupEntity>().insert_builder();
        ruvia::db_values_builder insertValues(insertColumns);
        insertValues.row({ db::uuid(insert, id), ruvia::db_expr::value(name), db::nullableUuid(insert, parentId), ruvia::db_expr::value(status), ruvia::db_expr::value(sortOrder), ruvia::db_expr::null_if(db::text(insert, ruvia::db_expr::value(remark)), ruvia::db_expr::value("")), db::uuid(insert, c.userId) });
        insertBuilder.insert_from(insertColumns, insertValues.query());
        (void)co_await insertBuilder.execute();
    }

    template <typename Context>
    ruvia::task<void> updateGroup(Context& c, std::string_view id, const UpdateDeviceGroupBody& body) {
        ruvia::db_query currentQuery;
        auto currentQueryBuilder = c.db().template repository<service::device::entities::DeviceGroupEntity>().query_builder();
        currentQueryBuilder.select({ { "created_by", ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_by">()) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(currentQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(currentQuery, id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">())))).owned()));
        const auto rows = co_await currentQueryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "设备分组不存在", 404);
        }
        co_await requireGroupOwner(c, rows.front()[0].value().value_or(std::string_view{}));
        co_await validateParent(c, body, std::string(id));

        ruvia::db_query update;
        auto updateBuilder = c.db().template repository<service::device::entities::DeviceGroupEntity>().update_builder();

        bool changed = false;
        const auto assign = [&](std::string_view column, const ruvia::db_expr& value) {
            updateBuilder.set({ column, value });
            changed = true;
        };
        if (body.template get<"name">()) {
            assign("name", ruvia::db_expr::value(body.template get<"name">()->view()));
        }
        if (body.template get<"parentId">()) {
            assign("parent_id", db::nullableUuid(update, body.template get<"parentId">()->view()));
        }
        if (body.template get<"status">()) {
            assign("status", ruvia::db_expr::value(body.template get<"status">()->view()));
        }
        if (body.template get<"sortOrder">()) {
            assign("sort_order", ruvia::db_expr::value(static_cast<std::int64_t>(*body.template get<"sortOrder">())));
        }
        if (body.template get<"remark">()) {
            assign("remark", ruvia::db_expr::null_if(db::text(update, ruvia::db_expr::value(body.template get<"remark">()->view())), ruvia::db_expr::value("")));
        }
        if (!changed) {
            co_return;
        }
        updateBuilder.set({ service::device::entities::DeviceGroupEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(update, id))).owned()));
        (void)co_await updateBuilder.execute();
    }

    template <typename Context>
    ruvia::task<void> removeGroup(Context& c, std::string_view id) {
        ruvia::db_query currentQuery;
        auto currentQueryBuilder = c.db().template repository<service::device::entities::DeviceGroupEntity>().query_builder();
        currentQueryBuilder.select({ { "created_by", ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_by">()) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(currentQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(currentQuery, id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">())))).owned()));
        const auto rows = co_await currentQueryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(17001, "设备分组不存在", 404);
        }
        co_await requireGroupOwner(c, rows.front()[0].value().value_or(std::string_view{}));
        ruvia::db_query childGroups;
        childGroups.select(ruvia::db_expr(db::integer(childGroups, 1)))
            .from(service::device::entities::DeviceGroupEntity::table_name())
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(childGroups, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"parent_id">()), ruvia::db_binary_operator::equal, db::uuid(childGroups, id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">())))).owned()));
        ruvia::db_query childDevices;
        childDevices.select(ruvia::db_expr(db::integer(childDevices, 1)))
            .from(service::device::entities::DeviceEntity::table_name())
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(childDevices, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">()), ruvia::db_binary_operator::equal, db::uuid(childDevices, id)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">())))).owned()));
        ruvia::db_query used;
        auto usedBuilder = c.db().template repository<entities::DeviceGroupEntity>().query_builder();
        usedBuilder.from_nothing().select({ { "used", ruvia::db_expr::binary(ruvia::db_predicate::exists(childGroups), ruvia::db_binary_operator::or_, ruvia::db_predicate::exists(childDevices)) } });
        const auto usedRows = co_await usedBuilder.get_raw_many();
        if (usedRows.front()[0].value().value_or(std::string_view{}) == "t") {
            service::common::fail(17004, "请先移除子分组和设备", 409);
        }
        ruvia::db_query removeQuery;
        auto removeQueryBuilder = c.db().template repository<service::device::entities::DeviceGroupEntity>().update_builder();
        removeQueryBuilder.set({ service::device::entities::DeviceGroupEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now") }).set({ service::device::entities::DeviceGroupEntity::column_name<"updated_at">(), ruvia::db_expr::call("now") }).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(removeQuery, id))).owned()));
        (void)co_await removeQueryBuilder.execute();
    }

  private:
    static std::int64_t toInt(std::string_view value, std::int64_t fallback = 0) {
        return service::utils::parseInt64(std::optional<std::string_view>{ value })
            .value_or(fallback);
    }

    static std::optional<double> parseDouble(std::string_view value) {
        while (!value.empty() && std::isspace(static_cast<unsigned char>(value.front()))) {
            value.remove_prefix(1);
        }
        while (!value.empty() && std::isspace(static_cast<unsigned char>(value.back()))) {
            value.remove_suffix(1);
        }
        if (value.empty()) {
            return std::nullopt;
        }
        return service::utils::decimal(value);
    }

    static double toDouble(std::string_view value, double fallback = 0) {
        return parseDouble(value).value_or(fallback);
    }

    struct HistoryPage {
        std::int64_t page;
        std::int64_t pageSize;
    };

    // 分页：按上报时间倒序取一页，total 为范围内全部记录数。
    // 不分页：按上报时间升序取范围内全部记录；total 至多数到 kHistoryRangeRecordLimit + 1，
    // 超过上限时不聚合任何记录，由调用方按 total 拒绝。计数与记录在同一语句快照内取得。
    template <typename Database>
    static auto historyQuery(Database&& database, std::string_view deviceId, std::string_view start, std::string_view end, std::optional<HistoryPage> page) {
        using DeviceData = service::device::entities::DeviceDataEntity;
        const auto inRange = [&](ruvia::db_query& query) {
            const auto reportTime = ruvia::db_expr::column(DeviceData::column_name<"report_time">(), "record");
            const auto timestamp = [&](std::string_view value) {
                return ruvia::db_expr(ruvia::db_expr::value(value)).cast(ruvia::db_data_type::timestamp_tz);
            };
            return db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(DeviceData::column_name<"device_id">(), "record"), ruvia::db_binary_operator::equal, db::uuid(query, deviceId)), ruvia::db_expr::binary(reportTime, ruvia::db_binary_operator::greater_equal, timestamp(start)), ruvia::db_expr::binary(reportTime, ruvia::db_binary_operator::less_equal, timestamp(end)), ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { db::jsonValue(query, ruvia::db_expr::column(DeviceData::column_name<"data">(), "record"), "values") }), ruvia::db_binary_operator::equal, ruvia::db_expr::value("object")));
        };
        const auto direction = page ? ruvia::order_direction::desc : ruvia::order_direction::asc;

        ruvia::db_query counted;
        if (page) {
            counted.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() }))).from(DeviceData::table_name(), "record").where(ruvia::db_predicate(ruvia::db_expr(inRange(counted)).owned()));
        } else {
            ruvia::db_query bounded;
            bounded.select(ruvia::db_expr(db::integer(bounded, 1))).from(DeviceData::table_name(), "record").where(ruvia::db_predicate(ruvia::db_expr(inRange(bounded)).owned())).limit(static_cast<std::uint64_t>(kHistoryRangeRecordLimit + 1));
            counted.select(ruvia::db_expr(ruvia::db_expr::aggregate("count", { ruvia::db_expr::star() }))).from(bounded, "bounded");
        }

        ruvia::db_query filtered;
        filtered
            .select({ ruvia::db_expr(ruvia::db_expr::column(DeviceData::column_name<"id">(), "record")), ruvia::db_expr(ruvia::db_expr::column(DeviceData::column_name<"protocol">(), "record")), ruvia::db_expr(ruvia::db_expr::column(DeviceData::column_name<"report_time">(), "record")), ruvia::db_expr(ruvia::db_expr::column(DeviceData::column_name<"source">(), "record")), ruvia::db_expr(ruvia::db_expr::column(DeviceData::column_name<"raw_payload_hex">(), "record")), ruvia::db_expr(ruvia::db_expr::column(DeviceData::column_name<"data">(), "record")) })
            .from(DeviceData::table_name(), "record")
            .where(ruvia::db_predicate(ruvia::db_expr(inRange(filtered)).owned()))
            .order_by(ruvia::db_expr::column(DeviceData::column_name<"report_time">(), "record"), direction)
            .add_order_by(ruvia::db_expr::column(DeviceData::column_name<"id">(), "record"), direction);
        if (page) {
            filtered.limit(static_cast<std::uint64_t>(page->pageSize)).offset(static_cast<std::uint64_t>((page->page - 1) * page->pageSize));
        } else {
            filtered.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::subquery(counted), ruvia::db_binary_operator::less_equal, db::integer(filtered, kHistoryRangeRecordLimit))).owned()));
        }

        ruvia::db_query normalized;
        ruvia::db_query normalizedValues;
        const auto point = ruvia::db_expr::column(kJsonEachValueColumn, "point");
        const auto pointValue = db::jsonValue(
            normalizedValues,
            point,
            "value"
        );
        const auto pointObject = db::andAll(
            normalizedValues,
            ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { point }), ruvia::db_binary_operator::equal, ruvia::db_expr::value("object")),
            ruvia::db_expr::binary(ruvia::db_expr::call("jsonb_typeof", { pointValue }), ruvia::db_binary_operator::equal, ruvia::db_expr::value("boolean"))
        );
        const auto pointBoolean = ruvia::db_expr(db::jsonText(normalizedValues, point, "value")).cast(ruvia::db_data_type::boolean);
        const auto pointNumber = ruvia::db_expr::case_when({ { pointBoolean, db::integer(normalizedValues, 1) } }, db::integer(normalizedValues, 0));
        const auto pointPath = ruvia::db_expr(ruvia::db_expr::array({ db::text(normalizedValues, "value") })).cast(ruvia::db_type_definition{ .data_type_ = ruvia::db_data_type::text, .array_ = true });
        const auto normalizedPoint = ruvia::db_expr::case_when({ { pointObject, ruvia::db_expr::call("jsonb_set", { point, pointPath, ruvia::db_expr::call("to_jsonb", { pointNumber }), db::boolean(normalizedValues, false) }) } }, point);
        const std::array<ruvia::db_source_column, 2> sourceColumns6{ { { .name_ = "key" }, { .name_ = "value" } } };
        normalizedValues
            .select(ruvia::db_expr(ruvia::db_expr::aggregate("jsonb_object_agg", { ruvia::db_expr::column(kJsonEachKeyColumn, "point"), normalizedPoint })))

            .from_function(
                ruvia::db_expr::call("jsonb_each", { ruvia::db_expr::coalesce({ db::jsonValue(normalizedValues, ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"data">(), "filtered"), "values"), ruvia::db_expr(ruvia::db_expr::value("{}")).cast(ruvia::db_data_type::jsonb) }) }),
                "point",
                { .lateral_ = true,
                  .columns_ = sourceColumns6 }
            );
        normalized
            .select({ ruvia::db_expr(ruvia::db_expr::star("filtered")), ruvia::db_expr(ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(normalizedValues), ruvia::db_expr(ruvia::db_expr::value("{}")).cast(ruvia::db_data_type::jsonb) })).as("normalized_values") })
            .from(filtered, "filtered");

        ruvia::db_query query;
        auto queryBuilder = database.template repository<service::device::entities::DeviceDataEntity>().query_builder("normalized");
        queryBuilder.with("counted", counted).with("filtered", filtered).with("normalized", normalized);
        const auto total = ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(counted), db::integer(query, 0) });
        const auto item = ruvia::db_expr::call("jsonb_build_object", { db::text(query, "id"), ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"id">(), "normalized"), db::text(query, "protocol"), ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"protocol">(), "normalized"), db::text(query, "reportTime"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"report_time">(), "normalized") }), db::text(query, "source"), ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"source">(), "normalized"), db::text(query, "functionCode"), db::jsonText(query, ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"data">(), "normalized"), "function_code"), db::text(query, "values"), ruvia::db_expr::column(kNormalizedValuesColumn, "normalized"), db::text(query, "rawPayloadHex"), ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::device::entities::DeviceDataEntity::column_name<"raw_payload_hex">(), "normalized"), ruvia::db_expr(ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb) }) });
        const std::array<ruvia::db_order_term, 2> historyOrder{ { ruvia::db_order_term{ ruvia::db_expr::column(DeviceData::column_name<"report_time">(), "normalized"), direction, ruvia::db_nulls_order::default_ },
                                                                  ruvia::db_order_term{ ruvia::db_expr::column(DeviceData::column_name<"id">(), "normalized"), direction, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("jsonb_agg", { item }, false, historyOrder), ruvia::db_expr(ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb) });
        // 不分页时整个范围即唯一一页：page 为 1，pageSize 等于返回条数，totalPages 为 0（无记录）或 1。
        const auto bigint = [&](std::int64_t value) {
            return ruvia::db_expr(ruvia::db_expr::value(value)).cast(ruvia::db_data_type::big_int);
        };
        const auto pageNumber = page ? bigint(page->page) : bigint(1);
        const auto pageSize = page ? bigint(page->pageSize) : total;
        const auto totalPages = page ? ruvia::db_expr(ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric), ruvia::db_binary_operator::divide, ruvia::db_expr(pageSize).cast(ruvia::db_data_type::numeric)) })).cast(ruvia::db_data_type::big_int)
                                     : ruvia::db_expr::least({ total, bigint(1) });
        queryBuilder.select({ { "value0", ruvia::db_expr(ruvia::db_expr::call("jsonb_build_object", { db::text(query, "list"), list, db::text(query, "total"), total, db::text(query, "page"), pageNumber, db::text(query, "pageSize"), pageSize, db::text(query, "totalPages"), totalPages })).cast(ruvia::db_data_type::text) }, { "value1", total } }).from_cte("normalized");
        return queryBuilder;
    }

    // 列顺序必须与 fillItem 的 row 下标严格对应。
    static ruvia::db_expr sortOrderExpression(ruvia::db_query& query, const ruvia::db_expr& protocolParams) {
        const auto sortText = db::jsonText(query, std::move(protocolParams), "sort_order");
        const auto numericSortOrder = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::coalesce({ sortText, ruvia::db_expr::value("") }), ruvia::db_binary_operator::regex, ruvia::db_expr::value("^-?[0-9]{1,9}$")), ruvia::db_expr(sortText).cast(ruvia::db_data_type::integer) } });
        return ruvia::db_expr::coalesce({ numericSortOrder, db::integer(query, 0) });
    }

    static void selectItemColumns(auto& target, ruvia::db_query& query) {
        const auto protocolParams = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "d");
        const auto endpoint = ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"endpoint">(), "l");
        const auto protocolConfig = ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"config">(), "p");
        const auto emptyJson = ruvia::db_expr(ruvia::db_expr::value("{}")).cast(ruvia::db_data_type::jsonb);
        const auto emptyArray = ruvia::db_expr(ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb);
        const auto nullableJsonText = [&](std::string_view key) {
            return ruvia::db_expr::null_if(db::jsonText(query, protocolParams, key), ruvia::db_expr::value(""));
        };
        const auto numericText = db::jsonText(query, protocolParams, "online_timeout");
        const auto numericOnlineTimeout = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::coalesce({ numericText, ruvia::db_expr::value("") }), ruvia::db_binary_operator::regex, ruvia::db_expr::value("^-?[0-9]{1,18}$")), ruvia::db_expr(numericText).cast(ruvia::db_data_type::integer) } });
        const auto onlineTimeout = ruvia::db_expr::coalesce({ numericOnlineTimeout, db::integer(query, 300) });
        const auto timezone = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(db::jsonText(query, protocolParams, "timezone"), ruvia::db_expr::value("")), ruvia::db_expr::value(service::message::device::kDefaultTimezone) });
        const auto edgeExecution = ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"execution">(), "l"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("edge"));

        ruvia::db_query functionCount;
        const auto functions = ruvia::db_expr::coalesce({ db::jsonValue(functionCount, ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"config">(), "p"), "funcs"), ruvia::db_expr(ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb) });
        const auto function = ruvia::db_expr::column(kJsonEachValueColumn, "function");
        const auto elements = ruvia::db_expr::coalesce({ db::jsonValue(functionCount, function, "elements"), ruvia::db_expr(ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb) });
        const auto responseElements = ruvia::db_expr::coalesce({ db::jsonValue(functionCount, function, "responseElements"), ruvia::db_expr(ruvia::db_expr::value("[]")).cast(ruvia::db_data_type::jsonb) });
        const auto elementCount = ruvia::db_expr::call("jsonb_array_length", { elements });
        const auto responseElementCount = ruvia::db_expr::call("jsonb_array_length", { responseElements });
        const std::array<ruvia::db_source_column, 1> sourceColumns7{ { { .name_ = "value" } } };
        functionCount
            .select(ruvia::db_expr(ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("sum", { ruvia::db_expr::binary(elementCount, ruvia::db_binary_operator::add, responseElementCount) }), db::integer(functionCount, 0) })))

            .from_function(ruvia::db_expr::call("jsonb_array_elements", { functions }), "function", { .columns_ = sourceColumns7 });
        const auto protocolElementCount = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"protocol">(), "p"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("Modbus")), ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ db::jsonValue(query, protocolConfig, "registers"), emptyArray }) }) }, { ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"protocol">(), "p"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("S7")), ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ db::jsonValue(query, protocolConfig, "areas"), emptyArray }) }) } }, ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"protocol">(), "p"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("SL651")), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(functionCount), db::integer(query, 0) }) } }, ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ db::jsonValue(query, protocolConfig, "points"), emptyArray }) })));

        target.select({ { "id", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "d")) }, { "name", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "d") }, { "value2", db::jsonText(query, protocolParams, "device_code") }, { "link_id", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "d")) }, { "value4", nullableJsonText("target_id") }, { "protocol_config_id", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_config_id">(), "d")) }, { "group_id", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">(), "d")) }, { "status", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"status">(), "d") }, { "value8", onlineTimeout }, { "value9", DeviceAccessService::remoteControlEnabled(query, protocolParams) }, { "value10", nullableJsonText("modbus_mode") }, { "value11", nullableJsonText("slave_id") }, { "value12", timezone }, { "value13", db::jsonText(query, db::jsonValue(query, protocolParams, "heartbeat"), "mode") }, { "value14", db::jsonText(query, db::jsonValue(query, protocolParams, "heartbeat"), "content") }, { "value15", db::jsonText(query, db::jsonValue(query, protocolParams, "registration"), "mode") }, { "value16", db::jsonText(query, db::jsonValue(query, protocolParams, "registration"), "content") }, { "remark", ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"remark">(), "d"), ruvia::db_expr::value("") }) }, { "created_by", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_by">(), "d")) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_at">(), "d") }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"updated_at">(), "d") }) }, { "value21", ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"name">(), "l"), ruvia::db_expr::value("") }) }, { "value22", ruvia::db_expr::coalesce({ db::jsonText(query, endpoint, "mode"), ruvia::db_expr::value("") }) }, { "protocol", ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"protocol">(), "l"), ruvia::db_expr::value("") }) }, { "value24", ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"name">(), "p") }, { "value25", ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"protocol">(), "p") }, { "value26", ruvia::db_expr::null_if(db::jsonText(query, protocolConfig, "readInterval"), ruvia::db_expr::value("")) }, { "value27", ruvia::db_expr::null_if(db::jsonText(query, protocolConfig, "storagePolicy"), ruvia::db_expr::value("")) }, { "value28", protocolElementCount }, { "value29", ruvia::db_expr::column(kAccessRankColumn, "d") }, { "edge_node_id", ruvia::db_expr::case_when({ { edgeExecution, db::text(query, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">(), "l")) } }) }, { "value31", ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"name">(), "en"), ruvia::db_expr::value("") }) }, { "imei", ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"imei">(), "en"), ruvia::db_expr::value("") }) }, { "value33", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(db::jsonText(query, endpoint, "transport"), ruvia::db_expr::value("")) } }) }, { "value34", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(db::jsonText(query, endpoint, "interface"), ruvia::db_expr::value("")) } }) }, { "value35", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(db::jsonText(query, endpoint, "mode"), ruvia::db_expr::value("")) } }) }, { "value36", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(db::jsonText(query, endpoint, "ip"), ruvia::db_expr::value("")) } }) }, { "value37", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(db::jsonText(query, endpoint, "port"), ruvia::db_expr::value("")) } }) }, { "value38", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(db::jsonText(query, endpoint, "baud_rate"), ruvia::db_expr::value("")) } }) }, { "value39", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(db::jsonText(query, endpoint, "data_bits"), ruvia::db_expr::value("")) } }) }, { "value40", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(db::jsonText(query, endpoint, "stop_bits"), ruvia::db_expr::value("")) } }) }, { "value41", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(db::jsonText(query, endpoint, "parity"), ruvia::db_expr::value("")) } }) }, { "debug_enabled", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"debug_enabled">(), "d") }, { "value43", ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"debug_enabled">(), "l") }, { "value44", ruvia::db_expr::coalesce({ db::jsonValue(query, protocolParams, "parameters"), ruvia::db_expr(ruvia::db_expr::value("{}")).cast(ruvia::db_data_type::jsonb) }) }, { "config", ruvia::db_expr::column(service::device::entities::DeviceModelEntity::column_name<"config">(), "p") }, { "sort_order", sortOrderExpression(query, protocolParams) } });
    }

    static std::vector<std::string> mqttCardPointIds(std::string_view wire) {
        const auto config = std::move(ruvia::parse_json<DeviceMqttCardConfiguration>(wire)).take_value();

        std::set<std::string, std::less<>> reported;
        const auto& reports = config.get<"reports">();
        if (reports) {
            for (const auto& report : *reports) {
                for (const auto& field : report.get<"pointFields">()) {
                    reported.emplace(field.get<"pointId">().view());
                }
            }
        }
        const auto visible = [&](const DeviceCardPoint& point) {
            if (const auto& visibility = config.get<"pointVisibility">(); visibility) {
                if (const auto overrideValue = visibility->get<ruvia::bool_value>(point.get<"id">().view()).value()) {
                    return static_cast<bool>(*overrideValue);
                }
            }
            return static_cast<bool>(point.get<"visible">().value_or(ruvia::bool_value{ true }));
        };
        std::vector<std::string> result;
        for (const auto& point : config.get<"points">()) {
            const bool mapped = reports ? reported.contains(point.get<"id">().view())
                                        : point.get<"field">() && !point.get<"field">()->view().empty();
            if (mapped && visible(point)) {
                result.emplace_back(point.get<"id">().view());
            }
        }
        if (const auto& derived = config.get<"derivedPoints">(); derived) {
            for (const auto& point : *derived) {
                if (visible(point)) {
                    result.emplace_back(point.get<"id">().view());
                }
            }
        }
        return result;
    }

    template <typename Context, typename Row>
    static void fillItem(Context& c, DeviceItemDto& item, Row&& row, const DeviceActor& actor) {
        auto parameters = std::move(ruvia::json_object::parse(row[44].value().value_or("{}"))).take_value();

        ruvia::json_object ownedParameters;
        ownedParameters = std::move(parameters);
        item.template set<"parameters">(std::move(ownedParameters));
        auto parameterConfig = std::move(ruvia::parse_json<service::common::DeviceParameterConfiguration>(row[45].value().value_or("{}"))).take_value();
        if (parameterConfig.template get<"identityProperty">()) {
            item.template set<"identityProperty">(*parameterConfig.template get<"identityProperty">());
        }
        if (parameterConfig.template get<"parameters">()) {
            item.template set<"parameterDefinitions">(std::move(*parameterConfig.template get<"parameters">()));
        }
        item.template set<"id">(row[0].value().value_or(std::string_view{}));
        item.template set<"name">(row[1].value().value_or(std::string_view{}));
        item.template set<"debugEnabled">(row[42].value().value_or("") == "t");
        item.template set<"linkDebugEnabled">(row[43].value().value_or("") == "t");
        item.template set<"deviceCode">(row[2].value().value_or(std::string_view{}));
        if (row[3].value().has_value()) {
            item.template set<"linkId">(row[3].value().value_or(std::string_view{}));
        }
        if (row[4].value().has_value()) {
            item.template set<"targetId">(row[4].value().value_or(std::string_view{}));
        }
        item.template set<"protocolConfigId">(row[5].value().value_or(std::string_view{}));
        if (row[6].value().has_value()) {
            item.template set<"groupId">(row[6].value().value_or(std::string_view{}));
        }
        item.template set<"sortOrder">(toInt(row[46].value().value_or(std::string_view{ "0" })));
        item.template set<"status">(row[7].value().value_or(std::string_view{}));
        item.template set<"onlineTimeout">(toInt(row[8].value().value_or(std::string_view{})));
        item.template set<"remoteControl">(row[9].value().value_or(std::string_view{}) == "t");
        if (row[10].value().has_value()) {
            item.template set<"modbusMode">(row[10].value().value_or(std::string_view{}));
        }
        if (row[11].value().has_value()) {
            item.template set<"slaveId">(toInt(row[11].value().value_or(std::string_view{})));
        }
        item.template set<"timezone">(row[12].value().value_or(std::string_view{}));
        {
            DevicePacketDto heartbeat{};
            if (row[13].value().has_value()) {
                heartbeat.template set<"mode">(row[13].value().value_or(std::string_view{}));
            }
            if (row[14].value().has_value()) {
                heartbeat.template set<"content">(row[14].value().value_or(std::string_view{}));
            }
            item.template set<"heartbeat">(std::move(heartbeat));
        }
        if (!row[30].value().has_value()) {
            DevicePacketDto registration{};
            if (row[15].value().has_value()) {
                registration.template set<"mode">(row[15].value().value_or(std::string_view{}));
            }
            if (row[16].value().has_value()) {
                registration.template set<"content">(row[16].value().value_or(std::string_view{}));
            }
            item.template set<"registration">(std::move(registration));
        }
        item.template set<"remark">(row[17].value().value_or(std::string_view{}));
        item.template set<"createdBy">(row[18].value().value_or(std::string_view{}));
        item.template set<"createdAt">(row[19].value().value_or(std::string_view{}));
        item.template set<"updatedAt">(row[20].value().value_or(std::string_view{}));
        item.template set<"linkName">(row[21].value().value_or(std::string_view{}));
        item.template set<"linkMode">(row[22].value().value_or(std::string_view{}));
        item.template set<"linkProtocol">(row[23].value().value_or(std::string_view{}));
        item.template set<"protocolName">(row[24].value().value_or(std::string_view{}));
        item.template set<"protocolType">(row[25].value().value_or(std::string_view{}));
        if (row[26].value().has_value()) {
            if (const auto value = parseDouble(row[26].value().value_or(std::string_view{}))) {
                item.template set<"readInterval">(*value);
            }
        }
        if (row[27].value().has_value()) {
            item.template set<"storagePolicy">(row[27].value().value_or(std::string_view{}));
        }
        const auto capabilities = DeviceAccessService::capabilities(
            actor,
            DeviceAccessService::rank(row[29].value().value_or(std::string_view{})),
            row[9].value().value_or(std::string_view{}) == "t"
        );
        item.template set<"elementCount">(toInt(row[28].value().value_or(std::string_view{})));
        if (row[25].value().value_or("") == "MQTT") {
            const auto points = mqttCardPointIds(row[45].value().value_or("{}"));
            ruvia::array<ruvia::string> ids{};
            for (const auto& id : points) {
                ids.emplace_back(id);
            }
            item.template set<"cardPointIds">(std::move(ids));
            item.template set<"elementCount">(static_cast<std::int64_t>(points.size()));
        }
        item.template set<"connected">(false);
        item.template set<"connectionState">("disconnected");
        item.template set<"runtimeState">("offline");
        item.template set<"elements">(ruvia::boxed_array<DeviceElementDto>{});
        item.template set<"canEdit">(capabilities.canEdit);
        item.template set<"canDelete">(capabilities.canDelete);
        item.template set<"canShare">(capabilities.canShare);
        item.template set<"canCommand">(capabilities.canCommand);
        item.template set<"accessLevel">(capabilities.accessLevel);
        if (row[30].value().has_value()) {
            item.template set<"edgeNodeId">(row[30].value().value_or(std::string_view{}));
            item.template set<"edgeNodeName">(row[31].value().value_or(std::string_view{}));
            item.template set<"edgeNodeImei">(row[32].value().value_or(std::string_view{}));
        }
        if (row[33].value().has_value()) {
            item.template set<"edgeTransport">(row[33].value().value_or(std::string_view{}));
        }
        if (row[34].value().has_value()) {
            item.template set<"edgeInterface">(row[34].value().value_or(std::string_view{}));
        }
        if (row[35].value().has_value()) {
            item.template set<"edgeMode">(row[35].value().value_or(std::string_view{}));
        }
        if (row[36].value().has_value()) {
            item.template set<"edgeIp">(row[36].value().value_or(std::string_view{}));
        }
        if (row[37].value().has_value()) {
            item.template set<"edgePort">(toInt(row[37].value().value_or(std::string_view{})));
        }
        if (row[38].value().has_value()) {
            item.template set<"serialBaudRate">(toInt(row[38].value().value_or(std::string_view{})));
        }
        if (row[39].value().has_value()) {
            item.template set<"serialDataBits">(toInt(row[39].value().value_or(std::string_view{})));
        }
        if (row[40].value().has_value()) {
            item.template set<"serialStopBits">(toInt(row[40].value().value_or(std::string_view{})));
        }
        if (row[41].value().has_value()) {
            item.template set<"serialParity">(row[41].value().value_or(std::string_view{}));
        }
    }

    template <typename Context, typename Item>
    static ruvia::task<void>
    fillLatest(Context& c, const std::map<std::string, Item*, std::less<>>& items) {
        if (items.empty()) {
            co_return;
        }
        auto pipeline = c.redis().pipeline();
        enum class ReplyKind { runtime,
                               latest,
                               edgeSession,
                               edgeDevice };

        struct ReplyBinding {
            ReplyKind kind;
            Item* item;
        };

        std::vector<ReplyBinding> bindings;
        bindings.reserve(items.size() * 3);
        for (const auto& [id, item] : items) {
            (void)id;
            if (!item->template get<"deviceCode">()) {
                continue;
            }
            // 原子核验连接租约与链路归属；读取不会延长租约，也不读取历史连接身份。
            pipeline.command(
                "EVAL",
                entities::kDeviceConnectionStateScript,
                "2",
                service::message::telemetry::runtimeKey(id),
                service::message::collector::connectionKey(id),
                service::message::collector::kLinkOwnerPrefix
            );
            bindings.push_back({ ReplyKind::runtime, item });
            pipeline.hget_all(service::message::telemetry::latestKey(id));
            bindings.push_back({ ReplyKind::latest, item });
            if (item->template get<"edgeNodeId">() &&
                item->template get<"edgeTransport">() &&
                item->template get<"edgeTransport">()->view() == "tcp") {
                pipeline.command(
                    "EXISTS",
                    service::message::edge::sessionKey(
                        item->template get<"edgeNodeId">()->view()
                    )
                );
                bindings.push_back({ ReplyKind::edgeSession, item });
                pipeline.command(
                    "HMGET",
                    service::message::edge::deviceStatusKey(
                        item->template get<"edgeNodeId">()->view(),
                        item->template get<"id">()->view()
                    ),
                    "state",
                    "reason",
                    "client_count",
                    "last_activity_at_ms"
                );
                bindings.push_back({ ReplyKind::edgeDevice, item });
            }
        }
        const auto replies = co_await std::move(pipeline).exec();
        for (std::size_t index = 0; index < bindings.size() && index < replies.size(); ++index) {
            const auto& binding = bindings[index];
            if (binding.kind == ReplyKind::runtime) {
                applyRuntime(*binding.item, replies[index]);
            } else if (binding.kind == ReplyKind::latest) {
                applyLatestElements(c, *binding.item, replies[index]);
            } else if (binding.kind == ReplyKind::edgeSession) {
                if (index + 1 < bindings.size() && index + 1 < replies.size() &&
                    bindings[index + 1].kind == ReplyKind::edgeDevice &&
                    bindings[index + 1].item == binding.item) {
                    applyEdgeRuntime(c, *binding.item, replies[index], replies[index + 1]);
                    ++index;
                }
            }
        }
    }

    static std::string redisArrayField(const ruvia::redis_value& value, std::size_t index) {
        if (value.kind() != ruvia::redis_value::kind_type::array) {
            return {};
        }
        const auto entries = value.array();
        if (index >= entries.size() || entries[index].kind() != ruvia::redis_value::kind_type::string) {
            return {};
        }
        return std::string(entries[index].string());
    }

    static std::optional<std::string> jsonString(const ruvia::json_value& object, std::string_view field) {
        const auto value = object.template get<ruvia::string>(field).value();
        if (!value) {
            return std::nullopt;
        }
        return std::string(value->view());
    }

    static std::int64_t jsonInt(const ruvia::json_value& object, std::string_view field, std::int64_t fallback) {
        if (const auto value = object.template get<ruvia::int64>(field).value()) {
            return static_cast<std::int64_t>(*value);
        }
        const auto raw = object.get<ruvia::json_value>(field).value();
        if (!raw) {
            return fallback;
        }
        return service::utils::parseInt64(std::optional<std::string_view>{ raw->view() })
            .value_or(fallback);
    }

    static double jsonDouble(const ruvia::json_value& object, std::string_view field, double fallback) {
        const auto raw = object.get<ruvia::json_value>(field).value();
        if (!raw) {
            return fallback;
        }
        return toDouble(raw->view(), fallback);
    }

    template <typename Item>
    static void applyRuntime(Item& item, const ruvia::redis_value& reply) {
        const auto reportTime = redisArrayField(reply, 1);
        if (!reportTime.empty()) {
            const auto milliseconds = toInt(reportTime);
            if (milliseconds > 0) {
                item.template set<"reportTime">(
                    service::common::utcTimestampFromMilliseconds(milliseconds)
                );
            }
        }
        const bool connected = !redisArrayField(reply, 0).empty();
        item.template set<"connected">(connected);
        item.template set<"connectionState">(
            connected ? "connected" : "disconnected"
        );
        // 在线状态由遥测运行投影按设备在线窗口计算并在到期时推送，客户端不再自行推导。
        const auto state = redisArrayField(reply, 2);
        item.template set<"runtimeState">(state == "online" ? "online" : "offline");
        const auto reason = redisArrayField(reply, 3);
        if (!reason.empty()) {
            item.template set<"runtimeReason">(reason);
        }
    }

    template <typename Context, typename Item>
    static void applyEdgeRuntime(
        Context& c,
        Item& item,
        const ruvia::redis_value& sessionReply,
        const ruvia::redis_value& reply
    ) {
        const bool nodeOnline =
            sessionReply.kind() == ruvia::redis_value::kind_type::integer &&
            sessionReply.integer() > 0;
        const auto lastActivity = redisArrayField(reply, 3);
        if (!nodeOnline) {
            item.template set<"connected">(false);
            item.template set<"connectionState">("disconnected");
            EdgeStatusDto status{};
            status.template set<"state">("offline");
            status.template set<"reason">("边缘节点离线");
            if (!lastActivity.empty()) {
                const auto milliseconds = toInt(lastActivity);
                if (milliseconds > 0) {
                    status.template set<"lastActivityAt">(
                        service::common::utcTimestampFromMilliseconds(milliseconds)
                    );
                }
            }
            item.template set<"edgeStatus">(std::move(status));
            return;
        }
        auto state = redisArrayField(reply, 0);
        if (state.empty()) {
            state = "connecting";
        }
        const bool connected = state == "connected" || state == "online";
        item.template set<"connected">(connected);
        item.template set<"connectionState">(
            connected ? "connected" : "disconnected"
        );
        EdgeStatusDto status{};
        status.template set<"state">(state);
        const auto reason = redisArrayField(reply, 1);
        if (!reason.empty()) {
            status.template set<"reason">(reason);
        }
        const auto clientCount = redisArrayField(reply, 2);
        if (!clientCount.empty()) {
            status.template set<"clientCount">(toInt(clientCount));
        }
        if (!lastActivity.empty()) {
            const auto milliseconds = toInt(lastActivity);
            if (milliseconds > 0) {
                status.template set<"lastActivityAt">(
                    service::common::utcTimestampFromMilliseconds(milliseconds)
                );
            }
        }
        item.template set<"edgeStatus">(std::move(status));
    }

    struct LatestElement final {
        bool visible = true;
        std::string quality;
        std::int64_t sort = 0;
        std::int64_t observedAt = 0;
        double scale = 1.0;
        std::int64_t decimals = -1;
        std::string id;
        std::string name;
        std::string value{ "-" };
        std::string unit;
        std::string dataType;
        std::string group;
        std::string encode;
    };

    template <typename Context, typename Item>
    static void applyLatestElements(Context& c, Item& item, const ruvia::redis_value& reply) {
        if (reply.kind() != ruvia::redis_value::kind_type::array) {
            return;
        }
        bool hasElementIds = false;
        std::set<std::string, std::less<>> elementIds;
        std::map<std::string, LatestElement, std::less<>> latest;

        const auto& entries = reply.array();
        for (std::size_t index = 0; index + 1 < entries.size(); index += 2) {
            if (entries[index].kind() != ruvia::redis_value::kind_type::string ||
                entries[index + 1].kind() != ruvia::redis_value::kind_type::string) {
                continue;
            }
            const auto field = entries[index].string();
            if (field == "_element_ids") {
                hasElementIds = true;
                const auto parsed = std::move(ruvia::json_value::parse(entries[index + 1].string())).take_value();
                if (parsed.is_object()) {
                    (void)parsed.for_each_field(
                        [&](std::string_view key, const ruvia::json_value&) {
                            if (!key.empty()) {
                                elementIds.emplace(key);
                            }
                            return true;
                        }
                    );
                }
                continue;
            }
            if (field.empty() || field.front() == '_') {
                continue;
            }
            const auto parsed = std::move(ruvia::json_value::parse(entries[index + 1].string())).take_value();
            if (!parsed.is_object()) {
                continue;
            }
            LatestElement element;
            element.id = jsonString(parsed, "id").value_or(std::string(field));
            element.name = jsonString(parsed, "name").value_or(element.id);
            element.dataType = jsonString(parsed, "dataType").value_or("");
            element.value = service::message::telemetry::canonicalPointText(
                jsonString(parsed, "value").value_or("-"),
                element.dataType
            );
            element.unit = jsonString(parsed, "unit").value_or("");
            if (const auto visible = parsed.template get<ruvia::bool_value>("visible").value()) {
                element.visible = static_cast<bool>(*visible);
            }
            element.quality = jsonString(parsed, "quality").value_or("missing");
            element.group = jsonString(parsed, "group").value_or("");
            element.encode = jsonString(parsed, "encode").value_or("");
            element.scale = jsonDouble(parsed, "scale", 1.0);
            element.decimals = jsonInt(parsed, "decimals", -1);
            element.sort = jsonInt(parsed, "sort", 0);
            element.observedAt = jsonInt(parsed, "observedAt", 0);
            const auto elementId = element.id;
            latest.insert_or_assign(elementId, std::move(element));
        }

        std::vector<LatestElement> elements;
        elements.reserve(latest.size());
        for (auto& [id, element] : latest) {
            if (hasElementIds && !elementIds.contains(id)) {
                continue;
            }
            elements.push_back(std::move(element));
        }
        std::sort(elements.begin(), elements.end(), [](const auto& left, const auto& right) {
            if (left.sort != right.sort) {
                return left.sort < right.sort;
            }
            return left.id < right.id;
        });
        ruvia::boxed_array<DeviceElementDto> dtos{};
        std::int64_t reportTime = 0;
        for (const auto& element : elements) {
            auto& dto = dtos.emplace_back();
            dto.template set<"id">(element.id)
                .template set<"name">(element.name)
                .template set<"value">(element.value)
                .template set<"unit">(element.unit)
                .template set<"visible">(element.visible)
                .template set<"quality">(element.quality)
                .template set<"scale">(element.scale)
                .template set<"decimals">(element.decimals);
            if (!element.group.empty()) {
                dto.template set<"group">(element.group);
            }
            if (!element.encode.empty()) {
                dto.template set<"encode">(element.encode);
            }
            reportTime = std::max(reportTime, element.observedAt);
        }
        item.template set<"elements">(std::move(dtos));
        if (reportTime > 0 && !item.template get<"reportTime">()) {
            item.template set<"reportTime">(
                service::common::utcTimestampFromMilliseconds(reportTime)
            );
        }
    }

    static std::string str(const ruvia::string& value) { return std::string(value.view()); }

    static std::string str(const std::optional<ruvia::string>& value) {
        return value ? std::string(value->view()) : std::string{};
    }

    // 未提供返回空串（SQL 里以 NULLIF 回退到默认或当前值）；提供则序列化为 {"mode":..,"content":..}
    static std::string packetJson(const std::optional<DevicePacketBody>& packet) {
        if (!packet) {
            return "";
        }
        std::string out = "{\"mode\":";
        out += service::utils::jsonQuoted(packet->template get<"mode">() ? packet->template get<"mode">()->view() : std::string_view("OFF"));
        if (packet->template get<"content">()) {
            out += ",\"content\":";
            out += service::utils::jsonQuoted(packet->template get<"content">()->view());
        }
        out.push_back('}');
        return out;
    }

    template <typename Context>
    ruvia::task<void> lockConnectionNodes(Context& c, ruvia::db_transaction& transaction, std::string_view prior, std::string_view next) {
        std::set<std::string> nodes;
        if (!prior.empty()) {
            nodes.emplace(prior);
        }
        if (!next.empty()) {
            nodes.emplace(next);
        }
        for (const auto& id : nodes) {
            if (!service::common::isUuid(id)) {
                service::common::fail(18002, "边缘节点 ID 无效", 400);
            }
            ruvia::db_query query;
            auto queryBuilder = transaction.template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
            queryBuilder.select({ { "id", ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">()) } }).where(ruvia::db_predicate(ruvia::db_expr((service::edge_node::entities::EdgeNodeEntity::column<"id">() == id).expression(query)).owned())).set_lock(ruvia::db_lock_options{});
            (void)co_await queryBuilder.get_raw_many();
        }
    }

    template <typename Context, typename Database>
    static ruvia::task<std::optional<DeviceExternalIoBody>> loadExternalIo(Context& c, Database&& database, std::string_view id) {
        using Source = entities::ExternalIoSourceEntity;
        ruvia::db_query query;
        auto builder = database.template repository<Source>().query_builder();
        builder.select({ { "model", db::text(query, Source::column<"protocol_config_id">().to_expr()) }, { "derived", Source::column<"derived_config">().to_expr() } })
            .where(ruvia::db_predicate(ruvia::db_expr((Source::column<"device_id">() == id).expression(query)).owned()));
        const auto rows = co_await builder.get_raw_many();
        if (rows.empty()) {
            co_return std::nullopt;
        }
        DeviceExternalIoBody result{};
        result.template set<"protocolConfigId">(rows.front()[0].value().value_or(""));
        const auto derived = std::move(ruvia::parse_json<service::protocol::DerivedPointsConfig>(rows.front()[1].value().value_or("{}"))).take_value();
        if (derived.template get<"derivedPoints">()) {
            result.template set<"derivedPoints">(*derived.template get<"derivedPoints">());
        }
        co_return result;
    }

    template <typename Body>
    static void validateStandaloneIo(const Body& body, std::string_view modelId) {
        if (body.template is_present<"externalIo">() &&
            (!body.template get<"externalIo">() || body.template get<"externalIo">()->template get<"protocolConfigId">().view() != modelId ||
             (body.template get<"externalIo">()->template get<"derivedPoints">() && !body.template get<"externalIo">()->template get<"derivedPoints">()->empty()))) {
            service::common::fail(18002, "独立外部 IO 只使用所选 IO 方案", 400);
        }
    }

    template <typename Context>
    static ruvia::task<void> clearExternalIo(Context& c, ruvia::db_transaction& transaction, std::string_view id) {
        using Source = entities::ExternalIoSourceEntity;
        ruvia::db_query query;
        auto builder = transaction.template repository<Source>().delete_builder();
        builder.where(ruvia::db_predicate(ruvia::db_expr((Source::column<"device_id">() == id).expression(query)).owned()));
        (void)co_await builder.execute();
    }

    // 写入后、提交前复核：设备所在边缘节点固件能计算其全部派生点（设备型号、外部 IO 方案、设备级）。
    static ruvia::task<void> requireEdgeDerivedFunctions(ruvia::db_transaction& transaction, std::string_view id) {
        if (const auto gap = co_await service::protocol::ProtocolService::deviceEdgeDerivedGap(transaction, id)) {
            service::common::fail(18002, gap->message, 400);
        }
    }

    template <typename Context>
    static ruvia::task<void> saveExternalIo(Context& c, ruvia::db_transaction& transaction, std::string_view id, std::string_view linkId, std::string_view primaryModelId, const DeviceExternalIoBody& input) {
        using Link = service::link::entities::LinkEntity;
        using Node = service::edge_node::entities::EdgeNodeEntity;
        using Model = service::protocol::entities::ProtocolConfigEntity;
        using Source = entities::ExternalIoSourceEntity;
        using Op = ruvia::db_binary_operator;
        ruvia::db_query query;
        auto builder = transaction.template repository<Link>().query_builder("l");
        builder.select({ { "node", db::text(query, Link::column<"edge_node_id">().with_alias("l").to_expr()) }, { "capability", Node::column<"capability">().with_alias("n").to_expr() }, { "model", Node::column<"model">().with_alias("n").to_expr() } })
            .template join<Node>(ruvia::db_join_type::inner, "n", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(Node::column<"id">().with_alias("n").to_expr(), Op::equal, Link::column<"edge_node_id">().with_alias("l").to_expr())).owned()))
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(Link::column<"id">().with_alias("l").to_expr(), Op::equal, db::uuid(query, linkId)), ruvia::db_expr::binary(Link::column<"execution">().with_alias("l").to_expr(), Op::equal, ruvia::db_expr::value("edge")), ruvia::db_expr::binary(Node::column<"enrollment_status">().with_alias("n").to_expr(), Op::equal, ruvia::db_expr::value("approved")))).owned()))
            .set_lock(ruvia::db_lock_options{});
        const auto nodes = co_await builder.get_raw_many();
        if (nodes.empty()) {
            service::common::fail(18002, "外部 IO 必须与设备采集链路属于同一边缘节点", 400);
        }
        const std::string nodeId(nodes.front()[0].value().value_or(""));
        const auto capability = std::move(ruvia::json_value::parse(nodes.front()[1].value().value_or("{}"))).take_value();
        const auto ioCapability = capability.template get<ruvia::json_value>("externalIo").value();
        if (!ioCapability || !static_cast<bool>(ioCapability->template get<ruvia::bool_value>("supported").value().value_or(ruvia::bool_value{ false }))) {
            service::common::fail(18002, "该边缘节点固件未声明外部 IO 能力，请先升级固件", 400);
        }
        ruvia::db_query modelsQuery;
        auto modelsBuilder = transaction.template repository<Model>().query_builder();
        const std::string ioModelId(input.template get<"protocolConfigId">().view());
        modelsBuilder.select({ { "id", db::text(modelsQuery, Model::column<"id">().to_expr()) }, { "protocol", Model::column<"protocol">().to_expr() }, { "config", Model::column<"config">().to_expr() } })
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(modelsQuery, ruvia::db_expr::binary((Model::column<"id">() == primaryModelId).expression(modelsQuery), Op::or_, (Model::column<"id">() == std::string_view(ioModelId)).expression(modelsQuery)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, Model::column<"deleted_at">().to_expr()), (Model::column<"enabled">() == true).expression(modelsQuery))).owned()))
            .set_lock(ruvia::db_lock_options{});
        const auto models = co_await modelsBuilder.get_raw_many();
        std::string primaryConfig = primaryModelId == ioModelId ? "{}" : "", ioConfig;
        for (const auto& row : models) {
            if (row[0].value().value_or("") == ioModelId && row[1].value().value_or("") == "ExternalIO") {
                ioConfig = row[2].value().value_or("{}");
            } else if (row[0].value().value_or("") == primaryModelId) {
                primaryConfig = row[2].value().value_or("{}");
            }
        }
        if (primaryConfig.empty() || ioConfig.empty()) {
            service::common::fail(18002, "采集协议或外部 IO 配置不存在或未启用", 400);
        }
        if (primaryModelId == ioModelId) {
            const auto protocols = capability.template get<ruvia::array<ruvia::string>>("protocols").value();
            if (!protocols || std::ranges::none_of(*protocols, [](const auto& protocol) {
                    return protocol.view() == "ExternalIO";
                })) {
                service::common::fail(18002, "节点固件不支持独立外部 IO，请先升级固件", 400);
            }
        }
        const auto io = std::move(ruvia::parse_json<service::protocol::ExternalIoConfig>(ioConfig)).take_value();
        service::protocol::ProtocolService::validateExternalIoCapability(io, nodes.front()[2].value().value_or(""), capability);
        co_await service::protocol::ProtocolService::requireExternalIoOutputs(transaction, nodeId, id, ioModelId, io);
        service::protocol::DerivedPointsConfig derived{};
        if (input.template get<"derivedPoints">()) {
            derived.template set<"derivedPoints">(*input.template get<"derivedPoints">());
        }
        const auto derivedJson = ruvia::to_json(derived);
        const std::array sources{ std::move(ruvia::json_value::parse(primaryConfig)).take_value(), std::move(ruvia::json_value::parse(ioConfig)).take_value() };
        (void)service::protocol::ProtocolService::validateDerivedPoints(std::move(ruvia::json_value::parse(std::string_view(derivedJson.data(), derivedJson.size()))).take_value(), sources);
        Source source;
        source.template set<"device_id">(id).template set<"link_id">(linkId).template set<"node_id">(nodeId).template set<"protocol_config_id">(ioModelId).template set<"derived_config">(std::string_view(derivedJson.data(), derivedJson.size()));
        (void)co_await transaction.template repository<Source>().insert(source);
    }

    // 扁平字段（必填/长度/枚举/范围/UUID/timezone）由声明式校验器保证；
    // 此处只做跨字段、依赖 DB 与协议相关的校验（保留 18002/18003 域码）。
    template <typename Context, typename Body>
    ruvia::task<void> validate(Context& c, ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const Body& body, bool required, std::string_view currentConfigId = {}) {
        if (const auto& parameters = body.template get<"parameters">(); parameters) {
            if (parameters->view().size() > 262144) {
                service::common::fail(18002, "固有属性最多 256 KiB", 400);
            }
            std::set<std::string> names;
            const bool valid = parameters->for_each_field([&](std::string_view name, const ruvia::json_value&) {
                return !name.empty() && name.size() <= 100 && name.front() != ' ' && name.back() != ' ' &&
                    name.find_first_of("\r\n\t") == std::string_view::npos && names.emplace(name).second && names.size() <= 256;
            });
            if (!valid) {
                service::common::fail(18002, "固有属性名须为 1–100 字节且不能重复，最多 256 项", 400);
            }
        }
        service::device::validatePacket(body.template get<"heartbeat">());
        service::device::validatePacket(body.template get<"registration">());
        const auto linkId = std::string(resolvedLinkId);
        const auto requestedConfigId = str(body.template get<"protocolConfigId">());
        const auto configId = requestedConfigId.empty() ? std::string(currentConfigId) : requestedConfigId;
        if (required && linkId.empty()) {
            service::common::fail(18003, "请选择通道", 400);
        }
        if (required && configId.empty()) {
            service::common::fail(18003, "请选择设备类型", 400);
        }

        const ruvia::string* code = [&]() -> const ruvia::string* {
            if constexpr (std::is_same_v<Body, CreateDeviceBody>) {
                return &body.template get<"deviceCode">();
            } else {
                const auto& value = body.template get<"deviceCode">();
                return value ? &*value : nullptr;
            }
        }();
        if (code) {
            if (code->view().empty() || code->view().size() > 100) {
                service::common::fail(18002, "设备编码长度必须在 1 - 100 之间", 400);
            }
            for (const auto character : code->view()) {
                if (!std::isalnum(static_cast<unsigned char>(character)) && character != '-' && character != '_') {
                    service::common::fail(18002, "设备编码只能包含字母、数字、连字符和下划线", 400);
                }
            }
        }
        if (body.template get<"groupId">() && !body.template get<"groupId">()->view().empty()) {
            ruvia::db_query groupQuery;
            auto groupQueryBuilder = transaction.template repository<service::device::entities::DeviceGroupEntity>().query_builder();
            groupQueryBuilder.select({ { "value0", db::integer(groupQuery, 1) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(groupQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(groupQuery, body.template get<"groupId">()->view())), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">())))).owned()));
            const auto group = co_await groupQueryBuilder.get_raw_many();
            if (group.empty()) {
                service::common::fail(18003, "设备分组不存在", 400);
            }
        }
        if (configId.empty() || linkId.empty()) {
            co_return;
        }

        ruvia::db_query relationQuery;
        auto relationQueryBuilder = transaction.template repository<service::link::entities::LinkEntity>().query_builder("l");
        relationQueryBuilder.select({ { "protocol", ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"protocol">(), "l") }, { "config", ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"config">(), "p") } }).template join<service::protocol::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "p", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"protocol">(), "p"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"protocol">(), "l"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(relationQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">(), "l"), ruvia::db_binary_operator::equal, db::uuid(relationQuery, linkId)), ruvia::db_expr::binary(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"id">(), "p"), ruvia::db_binary_operator::equal, db::uuid(relationQuery, configId)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"deleted_at">(), "l")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"deleted_at">(), "p")))).owned()));
        const auto relation = co_await relationQueryBuilder.get_raw_many();
        if (relation.empty()) {
            service::common::fail(18003, "通道或设备类型不存在，或协议不一致", 400);
        }
        const std::string configProtocol(relation.front()[0].value().value_or(""));
        if (const auto& values = body.template get<"parameters">(); values && configProtocol != "MQTT") {
            const auto definition = std::move(ruvia::parse_json<service::common::DeviceParameterConfiguration>(relation.front()[1].value().value_or("{}"))).take_value();

            if (const auto& fields = definition.template get<"parameters">(); fields) {
                for (const auto& field : *fields) {
                    const auto name = field.template get<"name">().view();
                    const auto value = values->template get<ruvia::json_value>(name).value();
                    if (value && !service::common::deviceParameterValueMatches(field.template get<"dataType">().view(), *value)) {
                        service::common::fail(18002, "固有属性类型不匹配: " + std::string(name), 400);
                    }
                }
            }
        }
        if (configProtocol == "MQTT" && (required || body.template get<"parameters">())) {
            try {
                if (!body.template get<"parameters">()) {
                    throw std::invalid_argument("请填写设备标识固有属性");
                }
                const auto values = std::move(ruvia::json_value::parse(body.template get<"parameters">()->view())).take_value();
                const auto config = std::move(ruvia::json_value::parse(relation.front()[1].value().value_or("{}"))).take_value();
                service::protocol::ProtocolService::validateMqttDeviceValues(config, values);
            } catch (const std::invalid_argument& error) {
                service::common::fail(18002, error.what(), 400);
            }
        }
        if (configProtocol == "SL651" &&
            (packetEnabled(body.template get<"heartbeat">()) || packetEnabled(body.template get<"registration">()))) {
            service::common::fail(18002, "SL651 设备不支持配置注册包或心跳包", 400);
        }
        if (configProtocol == "DLT645" && code) {
            if (code->view().size() != 12 || !std::all_of(code->view().begin(), code->view().end(), [](unsigned char c) {
                    return std::isdigit(c) != 0;
                })) {
                service::common::fail(18002, "DL/T645 表地址必须是 12 位数字，不足时左侧补零", 400);
            }
        }
        if (configProtocol == "SL651" && code) {
            if (code->view().size() != 10) {
                service::common::fail(18002, "SL651 遥测站地址必须是 10 位数字，不足时左侧补零", 400);
            }
            for (const auto character : code->view()) {
                if (!std::isdigit(static_cast<unsigned char>(character))) {
                    service::common::fail(18002, "SL651 设备编码必须是数字遥测站地址", 400);
                }
            }
        }
    }

    static bool packetEnabled(const std::optional<DevicePacketBody>& packet) {
        return packet && packet->template get<"mode">() && packet->template get<"mode">()->view() != "OFF";
    }

    template <typename Context, typename Body>
    ruvia::task<void> validateRuntimeIdentity(Context& c, ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const Body& body, std::optional<std::string> excludedId) {
        const std::string excluded = excludedId.value_or(std::string(kNilUuid));
        const std::string inLinkId = std::string(resolvedLinkId);
        const std::string inTargetId = str(body.template get<"targetId">());
        const std::string inConfigId = str(body.template get<"protocolConfigId">());
        const std::string inSlaveId =
            body.template get<"slaveId">() ? std::to_string(static_cast<std::int64_t>(*body.template get<"slaveId">())) : "";
        const std::string inRegistration = packetJson(body.template get<"registration">());
        const std::string inHeartbeat = packetJson(body.template get<"heartbeat">());
        ruvia::db_query currentDevice;
        currentDevice.select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">())), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_config_id">())), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">())) })
            .from(service::device::entities::DeviceEntity::table_name())
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(currentDevice, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(currentDevice, excluded)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">())))).owned()));
        ruvia::db_query candidateQuery;
        const auto currentParams = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "current");
        const auto candidateLink = ruvia::db_expr::coalesce({ db::nullableUuid(candidateQuery, inLinkId), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "current") });
        const auto candidateTarget = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(db::text(candidateQuery, ruvia::db_expr::value(inTargetId)), ruvia::db_expr::value("")), db::jsonText(candidateQuery, currentParams, "target_id"), ruvia::db_expr::value("") });
        const auto candidateConfig = ruvia::db_expr::coalesce({ db::nullableUuid(candidateQuery, inConfigId), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_config_id">(), "current") });
        const auto inputSlave = ruvia::db_expr::null_if(db::text(candidateQuery, ruvia::db_expr::value(inSlaveId)), ruvia::db_expr::value(""));
        const auto storedSlave = db::jsonText(candidateQuery, currentParams, "slave_id");
        const auto parseSlave = [&](const ruvia::db_expr& value) {
            return ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }), ruvia::db_binary_operator::regex, ruvia::db_expr::value("^-?[0-9]{1,18}$")), ruvia::db_expr(value).cast(ruvia::db_data_type::integer) } });
        };
        const auto candidateSlave = ruvia::db_expr::coalesce({ parseSlave(inputSlave), parseSlave(storedSlave), db::integer(candidateQuery, 1) });
        const auto defaultPacket = ruvia::db_expr(ruvia::db_expr::value(R"({"mode":"OFF"})")).cast(ruvia::db_data_type::jsonb);
        const auto candidateRegistration = ruvia::db_expr::coalesce({ ruvia::db_expr(ruvia::db_expr::null_if(db::text(candidateQuery, ruvia::db_expr::value(inRegistration)), ruvia::db_expr::value(""))).cast(ruvia::db_data_type::jsonb), db::jsonValue(candidateQuery, currentParams, "registration"), defaultPacket });
        const auto candidateHeartbeat = ruvia::db_expr::coalesce({ ruvia::db_expr(ruvia::db_expr::null_if(db::text(candidateQuery, ruvia::db_expr::value(inHeartbeat)), ruvia::db_expr::value(""))).cast(ruvia::db_data_type::jsonb), db::jsonValue(candidateQuery, currentParams, "heartbeat"), defaultPacket });
        const auto registrationModeExpr = ruvia::db_expr::call("upper", { ruvia::db_expr::coalesce({ db::jsonText(candidateQuery, candidateRegistration, "mode"), ruvia::db_expr::value("OFF") }) });
        const auto registrationContent = ruvia::db_expr::coalesce({ db::jsonText(candidateQuery, candidateRegistration, "content"), ruvia::db_expr::value("") });
        const auto registrationKeyExpr = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(registrationModeExpr, ruvia::db_binary_operator::equal, ruvia::db_expr::value("OFF")), ruvia::db_expr::value("OFF:") }, { ruvia::db_expr::binary(registrationModeExpr, ruvia::db_binary_operator::equal, ruvia::db_expr::value("HEX")), ruvia::db_expr::binary(db::text(candidateQuery, "HEX:"), ruvia::db_binary_operator::concat, ruvia::db_expr::call("upper", { ruvia::db_expr::call("regexp_replace", { registrationContent, ruvia::db_expr::value("\\s"), ruvia::db_expr::value(""), ruvia::db_expr::value("g") }) })) } }, ruvia::db_expr::binary(db::text(candidateQuery, "ASCII:"), ruvia::db_binary_operator::concat, registrationContent));
        const auto heartbeatModeExpr = ruvia::db_expr::call("upper", { ruvia::db_expr::coalesce({ db::jsonText(candidateQuery, candidateHeartbeat, "mode"), ruvia::db_expr::value("OFF") }) });
        auto candidateBuilder = transaction.template repository<service::link::entities::LinkEntity>().query_builder("link");
        candidateBuilder.with("current_device", currentDevice);
        candidateBuilder
            .select({ { "link_id", candidateLink }, { "mode", db::jsonText(candidateQuery, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"endpoint">(), "link"), "mode") }, { "protocol", ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"protocol">(), "protocol") }, { "target", candidateTarget }, { "slave", candidateSlave }, { "registration_mode", registrationModeExpr }, { "registration_key", registrationKeyExpr }, { "heartbeat_mode", heartbeatModeExpr } })
            .from_function(ruvia::db_expr::call("generate_series", { db::integer(candidateQuery, 1), db::integer(candidateQuery, 1) }), "base")
            .join_cte(ruvia::db_join_type::left, "current_device", "current", db::boolean(candidateQuery, true))
            .template join<service::link::entities::LinkEntity>(ruvia::db_join_type::inner, "link", ruvia::db_predicate(ruvia::db_expr(db::andAll(candidateQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">(), "link"), ruvia::db_binary_operator::equal, candidateLink), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"deleted_at">(), "link")))).owned()))
            .template join<service::protocol::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "protocol", ruvia::db_predicate(ruvia::db_expr(db::andAll(candidateQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"id">(), "protocol"), ruvia::db_binary_operator::equal, candidateConfig), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"deleted_at">(), "protocol")))).owned()))
            .limit(1);
        const auto candidate = co_await candidateBuilder.get_raw_many();
        if (candidate.empty()) {
            co_return;
        }

        const auto& current = candidate.front();
        const std::string linkId(current[0].value().value_or(std::string_view{}));
        const std::string linkMode(current[1].value().value_or(std::string_view{}));
        const std::string protocol(current[2].value().value_or(std::string_view{}));
        const std::string targetId(current[3].value().value_or(std::string_view{}));
        const auto slaveId = toInt(current[4].value().value_or(std::string_view{}));
        const std::string registrationMode(current[5].value().value_or(std::string_view{}));
        const std::string registrationKey(current[6].value().value_or(std::string_view{}));
        const std::string heartbeatMode(current[7].value().value_or(std::string_view{}));
        if (linkMode != "TCP Server" || protocol == "SL651") {
            if (registrationMode != "OFF" || heartbeatMode != "OFF") {
                service::common::fail(18002, protocol == "SL651" ? "SL651 设备不支持配置注册包或心跳包" : "仅 TCP Server 设备支持配置注册包或心跳包", 400);
            }
        }
        if (protocol != "Modbus" && protocol != "S7" && protocol != "MC" && protocol != "FINS") {
            co_return;
        }

        ruvia::db_query siblingsQuery;
        const auto siblingParams = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">(), "device");
        const auto siblingSlaveText = db::jsonText(
            siblingsQuery,
            siblingParams,
            "slave_id"
        );
        const auto siblingSlave = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::coalesce({ siblingSlaveText, ruvia::db_expr::value("") }), ruvia::db_binary_operator::regex, ruvia::db_expr::value("^-?[0-9]{1,18}$")), ruvia::db_expr(siblingSlaveText).cast(ruvia::db_data_type::integer) } }), db::integer(siblingsQuery, 1) });
        const auto siblingRegistration = db::jsonValue(
            siblingsQuery,
            siblingParams,
            "registration"
        );
        const auto siblingMode = ruvia::db_expr::call("upper", { ruvia::db_expr::coalesce({ db::jsonText(siblingsQuery, siblingRegistration, "mode"), ruvia::db_expr::value("OFF") }) });
        const auto siblingContent = ruvia::db_expr::coalesce({ db::jsonText(siblingsQuery, siblingRegistration, "content"), ruvia::db_expr::value("") });
        const auto siblingKey = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(siblingMode, ruvia::db_binary_operator::equal, ruvia::db_expr::value("OFF")), ruvia::db_expr::value("OFF:") }, { ruvia::db_expr::binary(siblingMode, ruvia::db_binary_operator::equal, ruvia::db_expr::value("HEX")), ruvia::db_expr::binary(db::text(siblingsQuery, "HEX:"), ruvia::db_binary_operator::concat, ruvia::db_expr::call("upper", { ruvia::db_expr::call("regexp_replace", { siblingContent, ruvia::db_expr::value("\\s"), ruvia::db_expr::value(""), ruvia::db_expr::value("g") }) })) } }, ruvia::db_expr::binary(db::text(siblingsQuery, "ASCII:"), ruvia::db_binary_operator::concat, siblingContent));
        auto siblingsQueryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().query_builder("device");
        siblingsQueryBuilder.select({ { "name", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">(), "device") }, { "value1", siblingSlave }, { "value2", ruvia::db_expr::coalesce({ db::jsonText(siblingsQuery, siblingParams, "target_id"), ruvia::db_expr::value("") }) }, { "value3", siblingMode }, { "value4", siblingKey } }).template join<service::protocol::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "config", ruvia::db_predicate(ruvia::db_expr(db::andAll(siblingsQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"id">(), "config"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_config_id">(), "device")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"deleted_at">(), "config")))).owned())).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(siblingsQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">(), "device"), ruvia::db_binary_operator::equal, db::uuid(siblingsQuery, linkId)), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device"), ruvia::db_binary_operator::not_equal, db::uuid(siblingsQuery, excluded)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">(), "device")), ruvia::db_expr::binary(ruvia::db_expr::column(service::protocol::entities::ProtocolConfigEntity::column_name<"protocol">(), "config"), ruvia::db_binary_operator::equal, ruvia::db_expr::value(protocol)))).owned())).order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">(), "device"));
        const auto siblings = co_await siblingsQueryBuilder.get_raw_many();

        if (linkMode == "TCP Client") {
            if (targetId.empty()) {
                co_return;
            }
            for (const auto& sibling : siblings) {
                if (sibling[2].value().value_or(std::string_view{}) != targetId) {
                    continue;
                }
                const std::string name(sibling[0].value().value_or(std::string_view{}));
                if (protocol == "S7" || protocol == "MC" || protocol == "FINS") {
                    service::common::fail(
                        18006,
                        protocol + " 同一目标地址只能关联一个设备，冲突设备: " + name,
                        409
                    );
                }
                if (toInt(sibling[1].value().value_or(std::string_view{})) == slaveId) {
                    service::common::fail(
                        18006,
                        "Modbus 同一目标地址下 Slave ID 重复，冲突设备: " + name,
                        409
                    );
                }
            }
            co_return;
        }
        if (linkMode != "TCP Server") {
            co_return;
        }

        if (protocol == "Modbus" && !siblings.empty()) {
            if (registrationMode == "OFF") {
                service::common::fail(18006, "Modbus TCP Server 链路存在多个设备时必须配置注册包", 409);
            }
            for (const auto& sibling : siblings) {
                const std::string name(sibling[0].value().value_or(std::string_view{}));
                if (sibling[3].value().value_or(std::string_view{}) == "OFF") {
                    service::common::fail(
                        18006,
                        "Modbus TCP Server 链路存在未配置注册包的设备: " + name,
                        409
                    );
                }
                if (sibling[4].value().value_or(std::string_view{}) == registrationKey && toInt(sibling[1].value().value_or(std::string_view{})) == slaveId) {
                    service::common::fail(
                        18006,
                        "Modbus 同一链路和注册码下 Slave ID 重复，冲突设备: " + name,
                        409
                    );
                }
            }
            co_return;
        }

        if (protocol == "S7" || protocol == "MC" || protocol == "FINS") {
            for (const auto& sibling : siblings) {
                if (sibling[4].value().value_or(std::string_view{}) == registrationKey) {
                    service::common::fail(18006, protocol + " TCP Server 同一链路下注册码重复，冲突设备: " + std::string(sibling[0].value().value_or(std::string_view{})), 409);
                }
            }
        }
    }

    template <typename Context, typename Body>
    ruvia::task<void> ensureUnique(Context& c, ruvia::db_transaction& transaction, std::string_view resolvedLinkId, const Body& body, std::optional<std::string> excludedId) {
        const auto& name = body.template get<"name">();
        const auto& code = body.template get<"deviceCode">();
        if constexpr (std::is_same_v<Body, UpdateDeviceBody>) {
            if (!name && !code) {
                co_return;
            }
        }
        const std::string nameValue = str(name);
        const std::string codeValue = str(code);
        const std::string linkValue = std::string(resolvedLinkId);
        const std::string excluded = excludedId.value_or(std::string(kNilUuid));
        ruvia::db_query query;
        ruvia::db_query currentLink;
        currentLink.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">())))
            .from(service::device::entities::DeviceEntity::table_name())
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(currentLink, excluded))).owned()))
            .limit(1);
        const auto nameMatch = db::andAll(
            query,
            ruvia::db_expr::binary(db::text(query, nameValue), ruvia::db_binary_operator::not_equal, db::text(query, "")),
            ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value(nameValue))
        );
        const auto codeMatch = db::andAll(
            query,
            ruvia::db_expr::binary(db::text(query, codeValue), ruvia::db_binary_operator::not_equal, db::text(query, "")),
            ruvia::db_expr::binary(db::jsonText(query, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">()), "device_code"), ruvia::db_binary_operator::equal, ruvia::db_expr::value(codeValue)),
            ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::coalesce({ db::nullableUuid(query, linkValue), ruvia::db_expr::subquery(currentLink) }))
        );
        auto queryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().query_builder();
        queryBuilder.select({ { "value0", db::integer(query, 1) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">())), ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::not_equal, db::uuid(query, excluded)), ruvia::db_expr::binary(nameMatch, ruvia::db_binary_operator::or_, codeMatch))).owned())).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(18004, "设备名称已存在或同一链路的设备编码重复", 409);
        }
    }

    // ----- 设备分组私有工具 -----

    template <typename Row>
    static void fillGroup(DeviceGroupItemDto& item, const Row& row, const DeviceActor& actor) {
        item.template set<"id">(row[0].value().value_or(std::string_view{}));
        item.template set<"name">(row[1].value().value_or(std::string_view{}));
        item.template set<"parentId">(row[2].value().value_or(std::string_view{}));
        item.template set<"status">(row[3].value().value_or(std::string_view{}));
        item.template set<"sortOrder">(toInt(row[4].value().value_or(std::string_view{})));
        item.template set<"remark">(row[5].value().value_or(std::string_view{}));
        item.template set<"deviceCount">(toInt(row[6].value().value_or(std::string_view{})));
        item.template set<"createdAt">(row[7].value().value_or(std::string_view{}));
        item.template set<"updatedAt">(row[8].value().value_or(std::string_view{}));
        item.template set<"canShare">(
            actor.canGroupShare &&
            (actor.superadmin ||
             row[9].value().value_or(std::string_view{}) == actor.userId)
        );
    }

    template <typename Context, typename Body>
    ruvia::task<void> validateParent(Context& c, const Body& body, std::optional<std::string> currentId) {
        const auto& parent = body.template get<"parentId">();
        if (!parent || parent->view().empty()) {
            co_return;
        }
        if (!service::common::isUuid(parent->view())) {
            service::common::fail(17002, "上级分组必须是 UUID", 400);
        }
        if (currentId && parent->view() == *currentId) {
            service::common::fail(17003, "上级分组不能是自身", 409);
        }
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceGroupEntity>().query_builder();
        queryBuilder.select({ { "value0", db::integer(query, 1) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(query, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(query, parent->view())), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">())))).owned())).limit(1);
        const auto exists = co_await queryBuilder.get_raw_many();
        if (exists.empty()) {
            service::common::fail(17003, "上级分组不存在", 400);
        }
    }

    template <typename Context>
    ruvia::task<void> requireGroupOwner(Context& c, std::string_view ownerId) {
        if (c.userId == ownerId) {
            co_return;
        }
        ruvia::db_query roles;
        roles.select(ruvia::db_expr(db::integer(roles, 1)))
            .from(service::user::entities::UserRoleEntity::table_name(), "ur")
            .join(ruvia::db_join_type::inner, service::role::entities::RoleEntity::table_name(), db::andAll(roles, ruvia::db_expr::binary(ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"id">(), "r"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::user::entities::UserRoleEntity::column_name<"role_id">(), "ur")), ruvia::db_expr::binary(ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"code">(), "r"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("superadmin")), ruvia::db_expr::binary(ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"status">(), "r"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"deleted_at">(), "r"))), "r")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserRoleEntity::column_name<"user_id">(), "ur"), ruvia::db_binary_operator::equal, db::uuid(roles, c.userId))).owned()))
            .limit(1);
        ruvia::db_query superadmin;
        auto superadminBuilder = c.db().template repository<service::user::entities::UserRoleEntity>().query_builder();
        superadminBuilder.from_nothing().select({ { "exists", ruvia::db_predicate::exists(roles) } });
        const auto rows = co_await superadminBuilder.get_raw_many();
        if (rows.front()[0].value().value_or(std::string_view{}) != "t") {
            service::common::fail(17005, "只能管理自己创建的设备分组", 403);
        }
    }

    // Change-feed ids come from producers outside this request; only UUIDs reach SQL casts.
    static std::vector<std::string> validIds(const std::vector<std::string>& ids) {
        std::vector<std::string> result;
        result.reserve(ids.size());
        for (const auto& id : ids) {
            if (service::common::isUuid(id)) {
                result.push_back(id);
            }
        }
        return result;
    }

    static ruvia::db_expr uuidList(ruvia::db_query& query, const std::vector<std::string>& ids) {
        std::vector<ruvia::db_expr> values;
        values.reserve(ids.size());
        for (const auto& id : ids) {
            values.push_back(db::uuid(query, id));
        }
        return ruvia::db_expr::list(values);
    }

    static void restrictIds(auto& target, ruvia::db_query& query, const ruvia::db_expr& column, const std::vector<std::string>& ids) {
        target.and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(column, ruvia::db_binary_operator::in, uuidList(query, ids))).owned()));
    }

    static constexpr std::string_view kNilUuid = "00000000-0000-0000-0000-000000000000";
};

class DeviceShareService {
  public:
    static DeviceShareService& instance() {
        static thread_local DeviceShareService service;
        return service;
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceShareItemDto>> list(Context& c, std::string_view deviceId) {
        (void)co_await DeviceAccessService::instance().require(c, deviceId, DeviceAccessLevel::owner, c.userId);
        ruvia::db_query currentDevice;
        currentDevice.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">())))
            .from(service::device::entities::DeviceEntity::table_name())
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(currentDevice, deviceId))).owned()));
        ruvia::db_query ancestor;
        ruvia::db_query ancestorRecursive;
        ancestor.select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "device_group")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"parent_id">(), "device_group")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"name">(), "device_group")) })
            .from(service::device::entities::DeviceGroupEntity::table_name(), "device_group")
            .join(ruvia::db_join_type::inner, "current_device", ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">(), "current_device"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "device_group")), "current_device")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">(), "device_group"))).owned()));
        ancestorRecursive
            .select({ ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "parent")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"parent_id">(), "parent")), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"name">(), "parent")) })
            .from(service::device::entities::DeviceGroupEntity::table_name(), "parent")
            .join(ruvia::db_join_type::inner, "ancestor_group", ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"parent_id">(), "child"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "parent")), "child")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">(), "parent"))).owned()));
        ancestor.combine(ruvia::db_set_operation::union_all, ancestorRecursive);

        ruvia::db_query direct;
        const auto directUser = ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"user_id">(), "access_grant"));
        const auto directSubjectType = ruvia::db_expr::case_when({ { directUser, db::text(direct, ruvia::db_expr::value("user")) } }, db::text(direct, ruvia::db_expr::value("department")));
        const auto directName = ruvia::db_expr::case_when({ { directUser, ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"nickname">(), "target_user"), ruvia::db_expr::value("")), ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"username">(), "target_user"), ruvia::db_expr::value("已删除用户") }) } }, ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"name">(), "target_department"), ruvia::db_expr::value("已删除部门") }));
        direct
            .select({ ruvia::db_expr(db::text(direct, ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"id">(), "access_grant"))), ruvia::db_expr(directSubjectType), ruvia::db_expr(ruvia::db_expr::coalesce({ db::text(direct, ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"user_id">(), "access_grant")), db::text(direct, ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"department_id">(), "access_grant")) })), ruvia::db_expr(directName), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"access_level">(), "access_grant")), ruvia::db_expr(db::text(direct, ruvia::db_expr::value("device"))), ruvia::db_expr(db::text(direct, ruvia::db_expr::value(""))), ruvia::db_expr(db::text(direct, ruvia::db_expr::value(""))), ruvia::db_expr(db::boolean(direct, false)), ruvia::db_expr(ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"created_at">(), "access_grant") })), ruvia::db_expr(ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"updated_at">(), "access_grant") })) })
            .from(service::device::entities::DeviceAccessGrantEntity::table_name(), "access_grant")
            .join(ruvia::db_join_type::left, service::user::entities::UserEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">(), "target_user"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"user_id">(), "access_grant")), "target_user")
            .join(ruvia::db_join_type::left, service::dept::entities::DeptEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"id">(), "target_department"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"department_id">(), "access_grant")), "target_department")
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"device_id">(), "access_grant"), ruvia::db_binary_operator::equal, db::uuid(direct, deviceId))).owned()));

        ruvia::db_query inherited;
        const auto inheritedUser = ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"user_id">(), "group_access"));
        const auto inheritedSubjectType = ruvia::db_expr::case_when({ { inheritedUser, db::text(inherited, ruvia::db_expr::value("user")) } }, db::text(inherited, ruvia::db_expr::value("department")));
        const auto inheritedName = ruvia::db_expr::case_when({ { inheritedUser, ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"nickname">(), "inherited_user"), ruvia::db_expr::value("")), ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"username">(), "inherited_user"), ruvia::db_expr::value("已删除用户") }) } }, ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"name">(), "inherited_department"), ruvia::db_expr::value("已删除部门") }));
        inherited
            .select({ ruvia::db_expr(db::text(inherited, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"id">(), "group_access"))), ruvia::db_expr(inheritedSubjectType), ruvia::db_expr(ruvia::db_expr::coalesce({ db::text(inherited, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"user_id">(), "group_access")), db::text(inherited, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"department_id">(), "group_access")) })), ruvia::db_expr(inheritedName), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"access_level">(), "group_access")), ruvia::db_expr(db::text(inherited, ruvia::db_expr::value("group"))), ruvia::db_expr(db::text(inherited, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "ancestor"))), ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"name">(), "ancestor")), ruvia::db_expr(db::boolean(inherited, true)), ruvia::db_expr(ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"created_at">(), "group_access") })), ruvia::db_expr(ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"updated_at">(), "group_access") })) })
            .from(service::device::entities::DeviceGroupAccessGrantEntity::table_name(), "group_access")
            .join(ruvia::db_join_type::inner, "ancestor_group", ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "ancestor"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"group_id">(), "group_access")), "ancestor")
            .join(ruvia::db_join_type::left, service::user::entities::UserEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">(), "inherited_user"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"user_id">(), "group_access")), "inherited_user")
            .join(ruvia::db_join_type::left, service::dept::entities::DeptEntity::table_name(), ruvia::db_expr::binary(ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"id">(), "inherited_department"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"department_id">(), "group_access")), "inherited_department");
        direct.combine(ruvia::db_set_operation::union_all, inherited);
        ruvia::db_query query;
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceAccessGrantEntity>().query_builder("device_share");

        const std::array<ruvia::borrowed_text, 3> sourceColumns8{ { "id", "parent_id", "name" } };
        const std::array<ruvia::borrowed_text, 11> sourceColumns9{ { "id", "subject_type", "subject_id", "subject_name", "access_level", "source_type", "source_group_id", "source_group_name", "inherited", "created_at", "updated_at" } };
        queryBuilder.with("current_device", currentDevice).with("ancestor_group", ancestor, { .recursive_ = true, .columns_ = sourceColumns8 }).with("device_share", direct, { .columns_ = sourceColumns9 });
        queryBuilder.select({ { "id", ruvia::db_expr::column("id", "device_share") }, { "subject_type", ruvia::db_expr::column("subject_type", "device_share") }, { "subject_id", ruvia::db_expr::column("subject_id", "device_share") }, { "subject_name", ruvia::db_expr::column("subject_name", "device_share") }, { "access_level", ruvia::db_expr::column("access_level", "device_share") }, { "source_type", ruvia::db_expr::column("source_type", "device_share") }, { "source_group_id", ruvia::db_expr::column("source_group_id", "device_share") }, { "source_group_name", ruvia::db_expr::column("source_group_name", "device_share") }, { "inherited", ruvia::db_expr::column("inherited", "device_share") }, { "created_at", ruvia::db_expr::column("created_at", "device_share") }, { "updated_at", ruvia::db_expr::column("updated_at", "device_share") } }).from_cte("device_share").order_by(ruvia::db_expr::column(kSubjectTypeColumn, "device_share")).add_order_by(ruvia::db_expr::column(kSubjectNameColumn, "device_share")).add_order_by(ruvia::db_expr::column(kInheritedColumn, "device_share")).add_order_by(ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"id">(), "device_share"));
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceShareItemDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"id">(row[0].value().value_or(std::string_view{}))
                .template set<"subjectType">(row[1].value().value_or(std::string_view{}))
                .template set<"subjectId">(row[2].value().value_or(std::string_view{}))
                .template set<"subjectName">(row[3].value().value_or(std::string_view{}))
                .template set<"accessLevel">(row[4].value().value_or(std::string_view{}))
                .template set<"sourceType">(row[5].value().value_or(std::string_view{}))
                .template set<"sourceGroupId">(row[6].value().value_or(std::string_view{}))
                .template set<"sourceGroupName">(row[7].value().value_or(std::string_view{}))
                .template set<"inherited">(row[8].value().value_or(std::string_view{}) == "t")
                .template set<"createdAt">(row[9].value().value_or(std::string_view{}))
                .template set<"updatedAt">(row[10].value().value_or(std::string_view{}));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceShareTargetDto>> targets(Context& c, std::string_view deviceId) {
        (void)co_await DeviceAccessService::instance().require(c, deviceId, DeviceAccessLevel::owner, c.userId);
        ruvia::db_query owner;
        owner.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_by">())))
            .from(service::device::entities::DeviceEntity::table_name())
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(owner, deviceId))).owned()))
            .limit(1);
        co_return co_await loadShareTargets(c, owner);
    }

    template <typename Context>
    ruvia::task<void> replace(Context& c, std::string_view deviceId, const ReplaceDeviceSharesBody& body) {
        auto decision =
            co_await DeviceAccessService::instance().require(c, deviceId, DeviceAccessLevel::owner, c.userId);
        auto shares = normalize(body);

        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kAcquisitionConfiguration);
        ruvia::db_query deviceQuery;
        auto deviceQueryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().query_builder();
        deviceQueryBuilder.select({ { "created_by", db::text(deviceQuery, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_by">())) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(deviceQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(deviceQuery, deviceId)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">())))).owned())).set_lock({ .mode_ = ruvia::db_row_lock::update });
        const auto deviceRows = co_await deviceQueryBuilder.get_raw_many();
        if (deviceRows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        const std::string ownerId(deviceRows.front()[0].value().value_or(std::string_view{}));

        co_await validateTargets(transaction, shares, ownerId);

        ruvia::db_query remove;
        auto removeBuilder = transaction.template repository<service::device::entities::DeviceAccessGrantEntity>().delete_builder();
        removeBuilder.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceAccessGrantEntity::column_name<"device_id">()), ruvia::db_binary_operator::equal, db::uuid(remove, deviceId))).owned()));
        (void)co_await removeBuilder.execute();
        for (const auto& share : shares) {
            const std::string userId = share.subjectType == "user" ? share.subjectId : "";
            const std::string departmentId =
                share.subjectType == "department" ? share.subjectId : "";
            const auto grantId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
            ruvia::db_query insert;
            const std::array<std::string_view, 6> insertColumns{ service::device::entities::DeviceAccessGrantEntity::column_name<"id">(), service::device::entities::DeviceAccessGrantEntity::column_name<"device_id">(), service::device::entities::DeviceAccessGrantEntity::column_name<"user_id">(), service::device::entities::DeviceAccessGrantEntity::column_name<"department_id">(), service::device::entities::DeviceAccessGrantEntity::column_name<"access_level">(), service::device::entities::DeviceAccessGrantEntity::column_name<"granted_by">() };
            auto insertBuilder = transaction.template repository<service::device::entities::DeviceAccessGrantEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ db::uuid(insert, grantId), db::uuid(insert, deviceId), db::nullableUuid(insert, userId), db::nullableUuid(insert, departmentId), ruvia::db_expr::value(share.accessLevel), db::uuid(insert, decision.actor.userId) });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
        }
        const auto auditId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const auto shareCount = static_cast<std::int64_t>(shares.size());
        ruvia::db_query audit;
        const std::array<std::string_view, 7> auditColumns{ service::device::entities::SecurityAuditLogEntity::column_name<"id">(), service::device::entities::SecurityAuditLogEntity::column_name<"actor_user_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"action">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_type">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"outcome">(), service::device::entities::SecurityAuditLogEntity::column_name<"details">() };
        auto auditBuilder = transaction.template repository<service::device::entities::SecurityAuditLogEntity>().insert_builder();
        ruvia::db_values_builder auditValues(auditColumns);
        auditValues.row({ db::uuid(audit, auditId), db::uuid(audit, decision.actor.userId), ruvia::db_expr::value("device.share.replace"), ruvia::db_expr::value("device"), db::uuid(audit, deviceId), ruvia::db_expr::value("success"), ruvia::db_expr::call("jsonb_build_object", { db::text(audit, "share_count"), ruvia::db_expr(ruvia::db_expr::value(shareCount)).cast(ruvia::db_data_type::integer) }) });
        auditBuilder.insert_from(auditColumns, auditValues.query());
        (void)co_await auditBuilder.execute();
        co_await transaction.commit();
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceShareItemDto>> listGroup(Context& c, std::string_view groupId) {
        (void)co_await DeviceAccessService::instance().requireGroupOwner(c, groupId, c.userId);
        ruvia::db_query query;
        const auto isUser = ruvia::db_expr::unary(ruvia::db_unary_operator::is_not_null, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"user_id">(), "access_grant"));
        const auto subjectType = ruvia::db_expr::case_when({ { isUser, db::text(query, ruvia::db_expr::value("user")) } }, db::text(query, ruvia::db_expr::value("department")));
        const auto subjectName = ruvia::db_expr::case_when({ { isUser, ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"nickname">(), "target_user"), ruvia::db_expr::value("")), ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"username">(), "target_user"), ruvia::db_expr::value("已删除用户") }) } }, ruvia::db_expr::coalesce({ ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"name">(), "target_department"), ruvia::db_expr::value("已删除部门") }));
        auto queryBuilder = c.db().template repository<service::device::entities::DeviceGroupAccessGrantEntity>().query_builder("access_grant");
        queryBuilder.select({ { "id", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"id">(), "access_grant")) }, { "value1", subjectType }, { "user_id", ruvia::db_expr::coalesce({ db::text(query, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"user_id">(), "access_grant")), db::text(query, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"department_id">(), "access_grant")) }) }, { "value3", subjectName }, { "access_level", ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"access_level">(), "access_grant") }, { "value5", db::text(query, ruvia::db_expr::value("group")) }, { "value6", db::text(query, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "target_group")) }, { "name", ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"name">(), "target_group") }, { "value8", db::boolean(query, false) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"created_at">(), "access_grant") }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"updated_at">(), "access_grant") }) } }).template join<service::device::entities::DeviceGroupEntity>(ruvia::db_join_type::inner, "target_group", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">(), "target_group"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"group_id">(), "access_grant"))).owned())).template join<service::user::entities::UserEntity>(ruvia::db_join_type::left, "target_user", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">(), "target_user"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"user_id">(), "access_grant"))).owned())).template join<service::dept::entities::DeptEntity>(ruvia::db_join_type::left, "target_department", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"id">(), "target_department"), ruvia::db_binary_operator::equal, ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"department_id">(), "access_grant"))).owned())).where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"group_id">(), "access_grant"), ruvia::db_binary_operator::equal, db::uuid(query, groupId))).owned())).order_by(subjectType).add_order_by(subjectName).add_order_by(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"id">(), "access_grant"));
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceShareItemDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"id">(row[0].value().value_or(std::string_view{}))
                .template set<"subjectType">(row[1].value().value_or(std::string_view{}))
                .template set<"subjectId">(row[2].value().value_or(std::string_view{}))
                .template set<"subjectName">(row[3].value().value_or(std::string_view{}))
                .template set<"accessLevel">(row[4].value().value_or(std::string_view{}))
                .template set<"sourceType">(row[5].value().value_or(std::string_view{}))
                .template set<"sourceGroupId">(row[6].value().value_or(std::string_view{}))
                .template set<"sourceGroupName">(row[7].value().value_or(std::string_view{}))
                .template set<"inherited">(false)
                .template set<"createdAt">(row[9].value().value_or(std::string_view{}))
                .template set<"updatedAt">(row[10].value().value_or(std::string_view{}));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceShareTargetDto>> groupTargets(Context& c, std::string_view groupId) {
        (void)co_await DeviceAccessService::instance().requireGroupOwner(c, groupId, c.userId);
        ruvia::db_query owner;
        owner.select(ruvia::db_expr(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_by">())))
            .from(service::device::entities::DeviceGroupEntity::table_name())
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(owner, groupId))).owned()))
            .limit(1);
        co_return co_await loadShareTargets(c, owner);
    }

    template <typename Context>
    ruvia::task<void> replaceGroup(Context& c, std::string_view groupId, const ReplaceDeviceSharesBody& body) {
        auto actor = co_await DeviceAccessService::instance().requireGroupOwner(c, groupId, c.userId);
        auto shares = normalize(body);
        auto transaction = co_await c.db().begin_transaction();
        co_await transaction.advisory_lock(service::message::lock::kAcquisitionConfiguration);
        ruvia::db_query groupQuery;
        auto groupQueryBuilder = transaction.template repository<service::device::entities::DeviceGroupEntity>().query_builder();
        groupQueryBuilder.select({ { "created_by", db::text(groupQuery, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_by">())) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(groupQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(groupQuery, groupId)), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">())))).owned())).set_lock({ .mode_ = ruvia::db_row_lock::update });
        const auto groupRows = co_await groupQueryBuilder.get_raw_many();
        if (groupRows.empty()) {
            service::common::fail(17001, "设备分组不存在", 404);
        }
        co_await validateTargets(transaction, shares, groupRows.front()[0].value().value_or(std::string_view{}));

        ruvia::db_query remove;
        auto removeBuilder = transaction.template repository<service::device::entities::DeviceGroupAccessGrantEntity>().delete_builder();
        removeBuilder.where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceGroupAccessGrantEntity::column_name<"group_id">()), ruvia::db_binary_operator::equal, db::uuid(remove, groupId))).owned()));
        (void)co_await removeBuilder.execute();
        for (const auto& share : shares) {
            const std::string userId = share.subjectType == "user" ? share.subjectId : "";
            const std::string departmentId =
                share.subjectType == "department" ? share.subjectId : "";
            const auto grantId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
            ruvia::db_query insert;
            const std::array<std::string_view, 6> insertColumns{ service::device::entities::DeviceGroupAccessGrantEntity::column_name<"id">(), service::device::entities::DeviceGroupAccessGrantEntity::column_name<"group_id">(), service::device::entities::DeviceGroupAccessGrantEntity::column_name<"user_id">(), service::device::entities::DeviceGroupAccessGrantEntity::column_name<"department_id">(), service::device::entities::DeviceGroupAccessGrantEntity::column_name<"access_level">(), service::device::entities::DeviceGroupAccessGrantEntity::column_name<"granted_by">() };
            auto insertBuilder = transaction.template repository<service::device::entities::DeviceGroupAccessGrantEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ db::uuid(insert, grantId), db::uuid(insert, groupId), db::nullableUuid(insert, userId), db::nullableUuid(insert, departmentId), ruvia::db_expr::value(share.accessLevel), db::uuid(insert, actor.userId) });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
        }
        const auto auditId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const auto shareCount = static_cast<std::int64_t>(shares.size());
        ruvia::db_query audit;
        const std::array<std::string_view, 7> auditColumns{ service::device::entities::SecurityAuditLogEntity::column_name<"id">(), service::device::entities::SecurityAuditLogEntity::column_name<"actor_user_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"action">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_type">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"outcome">(), service::device::entities::SecurityAuditLogEntity::column_name<"details">() };
        auto auditBuilder = transaction.template repository<service::device::entities::SecurityAuditLogEntity>().insert_builder();
        ruvia::db_values_builder auditValues(auditColumns);
        auditValues.row({ db::uuid(audit, auditId), db::uuid(audit, actor.userId), ruvia::db_expr::value("device_group.share.replace"), ruvia::db_expr::value("device_group"), db::uuid(audit, groupId), ruvia::db_expr::value("success"), ruvia::db_expr::call("jsonb_build_object", { db::text(audit, "share_count"), ruvia::db_expr(ruvia::db_expr::value(shareCount)).cast(ruvia::db_data_type::integer) }) });
        auditBuilder.insert_from(auditColumns, auditValues.query());
        (void)co_await auditBuilder.execute();
        co_await transaction.commit();
    }

  private:
    template <typename Context>
    static ruvia::task<ruvia::boxed_array<DeviceShareTargetDto>> loadShareTargets(Context& c, const ruvia::db_query& owner) {
        ruvia::db_query users;
        users.select({ ruvia::db_expr(db::text(users, ruvia::db_expr::value("user"))), ruvia::db_expr(db::text(users, ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">(), "target"))), ruvia::db_expr(ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"nickname">(), "target"), ruvia::db_expr::value("")), ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"username">(), "target") })) })
            .from(service::user::entities::UserEntity::table_name(), "target")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(users, ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"status">(), "target"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"deleted_at">(), "target")), ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">(), "target"), ruvia::db_binary_operator::not_equal, ruvia::db_expr::subquery(owner)))).owned()));
        ruvia::db_query departments;
        departments.select({ ruvia::db_expr(db::text(departments, ruvia::db_expr::value("department"))), ruvia::db_expr(db::text(departments, ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"id">(), "department"))), ruvia::db_expr(ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"name">(), "department")) })
            .from(service::dept::entities::DeptEntity::table_name(), "department")
            .where(ruvia::db_predicate(ruvia::db_expr(db::andAll(departments, ruvia::db_expr::binary(ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"status">(), "department"), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"deleted_at">(), "department")))).owned()));
        users.combine(ruvia::db_set_operation::union_all, departments);
        ruvia::db_query query;
        const std::array<ruvia::borrowed_text, 3> sourceColumns{ { "subject_type", "subject_id", "subject_name" } };
        auto queryBuilder = c.db().template repository<service::user::entities::UserEntity>().query_builder("share_target");
        queryBuilder.with("share_target", users, { .columns_ = sourceColumns })
            .select({ { "subject_type", ruvia::db_expr::column("subject_type", "share_target") }, { "subject_id", ruvia::db_expr::column("subject_id", "share_target") }, { "subject_name", ruvia::db_expr::column("subject_name", "share_target") } })
            .from_cte("share_target")
            .order_by(ruvia::db_expr::column(kSubjectTypeColumn, "share_target"))
            .add_order_by(ruvia::db_expr::column(kSubjectNameColumn, "share_target"))
            .add_order_by(ruvia::db_expr::column(kSubjectIdColumn, "share_target"));
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceShareTargetDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"subjectType">(row[0].value().value_or(std::string_view{})).template set<"subjectId">(row[1].value().value_or(std::string_view{})).template set<"subjectName">(row[2].value().value_or(std::string_view{}));
        }
        co_return result;
    }

    struct NormalizedShare final {
        std::string subjectType;
        std::string subjectId;
        std::string accessLevel;
    };

    static std::vector<NormalizedShare> normalize(const ReplaceDeviceSharesBody& body) {
        std::vector<NormalizedShare> shares;
        shares.reserve(body.template get<"shares">().size());
        std::set<std::string, std::less<>> uniqueSubjects;
        for (const auto& item : body.template get<"shares">()) {
            if (!item.template get<"subjectType">() || !item.template get<"subjectId">() || !item.template get<"accessLevel">()) {
                service::common::fail(18010, "分享对象参数不完整", 400);
            }
            NormalizedShare share{ std::string(item.template get<"subjectType">()->view()),
                                   std::string(item.template get<"subjectId">()->view()),
                                   std::string(item.template get<"accessLevel">()->view()) };
            if (share.subjectType != "user" && share.subjectType != "department") {
                service::common::fail(18010, "分享对象类型无效", 400);
            }
            if (!service::common::isUuid(share.subjectId)) {
                service::common::fail(18010, "分享对象 ID 必须是 UUID", 400);
            }
            if (share.accessLevel != "view" && share.accessLevel != "operate") {
                service::common::fail(18010, "设备访问级别无效", 400);
            }
            if (!uniqueSubjects.emplace(share.subjectType + ":" + share.subjectId).second) {
                service::common::fail(18010, "分享对象不能重复", 400);
            }
            shares.emplace_back(std::move(share));
        }
        return shares;
    }

    static ruvia::task<void> validateTargets(ruvia::db_transaction& transaction, const std::vector<NormalizedShare>& shares, std::string_view ownerId) {
        for (const auto& share : shares) {
            if (share.subjectType == "user") {
                if (share.subjectId == ownerId) {
                    service::common::fail(18010, "不能向资源所有者重复授权", 400);
                }
                ruvia::db_query targetQuery;
                auto targetQueryBuilder = transaction.template repository<service::user::entities::UserEntity>().query_builder();
                targetQueryBuilder.select({ { "value0", db::integer(targetQuery, 1) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(targetQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(targetQuery, share.subjectId)), ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"status">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"deleted_at">())))).owned())).limit(1);
                const auto target = co_await targetQueryBuilder.get_raw_many();
                if (target.empty()) {
                    service::common::fail(18010, "包含不存在或已禁用的用户", 400);
                }
            } else {
                ruvia::db_query targetQuery;
                auto targetQueryBuilder = transaction.template repository<service::dept::entities::DeptEntity>().query_builder();
                targetQueryBuilder.select({ { "value0", db::integer(targetQuery, 1) } }).where(ruvia::db_predicate(ruvia::db_expr(db::andAll(targetQuery, ruvia::db_expr::binary(ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"id">()), ruvia::db_binary_operator::equal, db::uuid(targetQuery, share.subjectId)), ruvia::db_expr::binary(ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"status">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled")), ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, ruvia::db_expr::column(service::dept::entities::DeptEntity::column_name<"deleted_at">())))).owned())).limit(1);
                const auto target = co_await targetQueryBuilder.get_raw_many();
                if (target.empty()) {
                    service::common::fail(18010, "包含不存在或已禁用的部门", 400);
                }
            }
        }
    }
};

} // namespace service::device
