#pragma once

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/advisory_lock.h"
#include "service/common/database.h"
#include "service/common/device_parameter.h"
#include "service/common/feature_ports.h"
#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/common/message_edge.h"
#include "service/common/message_envelope.h"
#include "service/common/message_rpc.h"
#include "service/common/timestamp.h"
#include "service/common/uuid.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.error.h"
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
#include "service/utils/log.h"
#include "service/utils/number.h"
#include "service/utils/redis.h"
#include "service/utils/uuid.h"

namespace service::device {

namespace sql = service::common::database;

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
            co_return co_await c.template authorization<DeviceActor>("device-actor:" + std::string(userId), std::move(load));
        } else {
            co_return co_await resolveActor(c, userId);
        }
    }

    template <typename Context>
    ruvia::task<DeviceActor> resolveActor(Context& c, std::string_view userId) const {
        const auto roleCode = ruvia::db_expr::table_column("role", service::role::entities::RoleEntity::column_name<"code">());
        const auto isSuperadmin = ruvia::db_expr::binary(roleCode, ruvia::db_binary_operator::equal, ruvia::db_expr::value("superadmin"));
        const auto permissions = ruvia::db_expr::table_column("role", service::role::entities::RoleEntity::column_name<"permissions">());
        const auto hasWildcard = ruvia::pg_expr::json_has_key(permissions, "*");
        const auto permission = [&](std::string_view value) {
            return ruvia::pg_expr::json_has_key(permissions, value);
        };
        const auto capability = [&](std::string_view value) {
            return ruvia::db_expr::binary(ruvia::db_expr::binary(isSuperadmin, ruvia::db_binary_operator::or_, hasWildcard), ruvia::db_binary_operator::or_, permission(value));
        };
        const auto boolOr = [&](const ruvia::db_expr& expression) {
            return ruvia::db_expr::coalesce({ ruvia::pg_expr::bool_or(expression), sql::boolean(false) });
        };
        auto queryBuilder = db(c).template repository<service::user::entities::UserEntity>().query_builder("actor");
        queryBuilder.select({ { "id", ruvia::db_expr::coalesce({ sql::text(ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"id">())), ruvia::db_expr::value("") }) }, { "value1", boolOr(isSuperadmin) }, { "value2", boolOr(capability("iot:device:edit")) }, { "value3", boolOr(capability("iot:device:delete")) }, { "value4", boolOr(capability("iot:device:share")) }, { "value5", boolOr(capability("iot:device:command")) }, { "value6", boolOr(capability("iot:device-group:share")) }, { "value7", ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"materialized_path">()), ruvia::db_expr::value("") }) } }).template join<service::dept::entities::DeptEntity>(ruvia::db_join_type::left, "department", (ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"id">()) == ruvia::db_expr::table_column("actor", service::user::entities::UserEntity::column_name<"department_id">())) && (ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"status">()) == ruvia::db_expr::value("enabled")) && ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"deleted_at">()).is_null()).template join<service::user::entities::UserRoleEntity>(ruvia::db_join_type::left, "user_role", ruvia::db_expr::table_column("user_role", service::user::entities::UserRoleEntity::column_name<"user_id">()) == ruvia::db_expr::table_column("actor", service::user::entities::UserEntity::column_name<"id">())).template join<service::role::entities::RoleEntity>(ruvia::db_join_type::left, "role", (ruvia::db_expr::table_column("role", service::role::entities::RoleEntity::column_name<"id">()) == ruvia::db_expr::table_column("user_role", service::user::entities::UserRoleEntity::column_name<"role_id">())) && (ruvia::db_expr::table_column("role", service::role::entities::RoleEntity::column_name<"status">()) == ruvia::db_expr::value("enabled")) && ruvia::db_expr::table_column("role", service::role::entities::RoleEntity::column_name<"deleted_at">()).is_null()).where((ruvia::db_expr::table_column("actor", service::user::entities::UserEntity::column_name<"id">()) == sql::uuid(userId)) && (ruvia::db_expr::table_column("actor", service::user::entities::UserEntity::column_name<"status">()) == ruvia::db_expr::value("enabled")) && ruvia::db_expr::table_column("actor", service::user::entities::UserEntity::column_name<"deleted_at">()).is_null()).group_by({ ruvia::db_expr::table_column("actor", service::user::entities::UserEntity::column_name<"id">()), ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"id">()), ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"materialized_path">()) });
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(service::common::kTokenInvalidErrorCode, "用户状态无效", 401);
        }
        const auto& row = rows.front();
        DeviceActor result;
        result.userId = userId;
        result.departmentId = row[0].template as<std::string>().value_or(std::string{});
        result.departmentPath = row[7].template as<std::string>().value_or(std::string{});
        result.superadmin = row[1].template as<bool>().value_or(false);
        result.canEdit = row[2].template as<bool>().value_or(false);
        result.canDelete = row[3].template as<bool>().value_or(false);
        result.canShare = row[4].template as<bool>().value_or(false);
        result.canCommand = row[5].template as<bool>().value_or(false);
        result.canGroupShare = row[6].template as<bool>().value_or(false);
        co_return result;
    }

    template <typename Context>
    ruvia::task<DeviceActor> requireGroupOwner(Context& c, std::string_view groupId, std::string_view userId) const {
        auto currentActor = co_await actor(c, userId);
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceGroupEntity>().query_builder();
        queryBuilder.select({ { "created_by", sql::text(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(groupId)) && ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null()).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18007, "设备分组不存在", 404);
        }
        if (!currentActor.superadmin && rows.front()[0].template as<std::string_view>().value_or(std::string_view{}) != currentActor.userId) {
            service::common::fail(18015, "只能分享自己创建的设备分组", 403);
        }
        co_return currentActor;
    }

    template <typename Context>
    ruvia::task<DeviceAccessDecision> require(Context& c, std::string_view deviceId, DeviceAccessLevel minimum, std::string_view userId) const {
        auto currentActor = co_await actor(c, userId);
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("device");
        addScopedDevicesCtes(queryBuilder, currentActor);

        queryBuilder.select({ { "value0", ruvia::db_expr::table_column("device", kAccessRankColumn) } }).from_cte("scoped_device").where(ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId)).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        const auto level = rank(rows.front()[0].template as<std::int64_t>().value_or(0));
        if (level == DeviceAccessLevel::none) {
            service::common::fail(18001, "设备不存在", 404);
        }
        if (level < minimum) {
            service::common::fail(18005, "设备权限不足", 403);
        }
        co_return DeviceAccessDecision{ std::move(currentActor), level };
    }

    template <typename Context>
    ruvia::task<DeviceActor> requireAll(Context& c, std::span<const std::string> deviceIds, DeviceAccessLevel minimum, std::string_view userId) const {
        auto currentActor = co_await actor(c, userId);
        if (deviceIds.empty()) {
            co_return currentActor;
        }
        std::set<std::string, std::less<>> uniqueIds(deviceIds.begin(), deviceIds.end());
        std::vector<ruvia::db_expr> idValues;
        idValues.reserve(uniqueIds.size());
        for (const auto& deviceId : uniqueIds) {
            idValues.push_back(sql::uuid(deviceId));
        }
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("device");
        addScopedDevicesCtes(queryBuilder, currentActor);
        queryBuilder
            .select({ { "id", ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"id">()).cast(ruvia::db_data_type::text) }, { "value0", ruvia::db_expr::table_column("device", kAccessRankColumn) } })
            .from_cte("scoped_device")
            .where(ruvia::db_expr::binary(ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::in, ruvia::db_expr::list(idValues)).is_true());
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.size() != uniqueIds.size()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        for (const auto& row : rows) {
            const auto level = rank(row[1].template as<std::int64_t>().value_or(0));
            if (level == DeviceAccessLevel::none) {
                service::common::fail(18001, "设备不存在", 404);
            }
            if (level < minimum) {
                service::common::fail(18005, "设备权限不足", 403);
            }
        }
        co_return currentActor;
    }

    static ruvia::db_expr subjectGrantPredicate(const DeviceActor& actor, std::string_view grantAlias, std::string_view deptAlias) {
        using Grant = service::auth::entities::ResourceGrantEntity;
        using Dept = service::dept::entities::DeptEntity;
        using Op = ruvia::db_binary_operator;
        const auto userCond = ruvia::db_expr::binary(
            ruvia::db_expr::binary(Grant::column<"subject_type">(grantAlias).to_expr(), Op::equal, ruvia::db_expr::value("user")),
            Op::and_,
            ruvia::db_expr::binary(Grant::column<"subject_id">(grantAlias).to_expr(), Op::equal, sql::uuid(actor.userId))
        );
        if (actor.departmentPath.empty()) {
            return userCond;
        }
        const auto deptCond = ruvia::db_expr::binary(
            ruvia::db_expr::binary(Grant::column<"subject_type">(grantAlias).to_expr(), Op::equal, ruvia::db_expr::value("dept")),
            Op::and_,
            ruvia::db_expr::binary(
                Dept::column<"id">(deptAlias).to_expr().is_not_null(),
                Op::and_,
                ruvia::db_expr::call("starts_with", { ruvia::db_expr::value(actor.departmentPath), Dept::column<"materialized_path">(deptAlias).to_expr() }).is_true()
            )
        );
        return ruvia::db_expr::binary(userCond, Op::or_, deptCond);
    }

    // Append the actor-scoped device relations to a query.  The CTEs are deliberately public
    // so callers can compose their own projection, ordering and pagination without embedding SQL.
    static void addScopedDevicesCtes(auto& target, const DeviceActor& actor) {
        using Grant = service::auth::entities::ResourceGrantEntity;
        using Dept = service::dept::entities::DeptEntity;
        using Group = service::device::entities::DeviceGroupEntity;
        using Device = service::device::entities::DeviceEntity;
        using Op = ruvia::db_binary_operator;

        ruvia::db_query shared;
        ruvia::db_query sharedRecursive;
        shared.select({ Group::column<"id">("granted_group").to_expr(), accessLevelRank(Grant::column<"actions">("access_grant").to_expr()) })
            .from(Grant::table_name(), "access_grant")
            .join(ruvia::db_join_type::inner, Group::table_name(), "granted_group", sql::andAll(sql::text(Group::column<"id">("granted_group").to_expr()) == Grant::column<"resource_id">("access_grant").to_expr(), Group::column<"deleted_at">("granted_group").is_null()))
            .join(ruvia::db_join_type::left, Dept::table_name(), "grant_dept", Grant::column<"subject_type">("access_grant").to_expr() == ruvia::db_expr::value("dept") && Dept::column<"id">("grant_dept").to_expr() == Grant::column<"subject_id">("access_grant").to_expr() && Dept::column<"deleted_at">("grant_dept").is_null())
            .where((Grant::column<"resource_type">("access_grant").to_expr() == ruvia::db_expr::value("device_group")) && subjectGrantPredicate(actor, "access_grant", "grant_dept").is_true() && sql::boolean(actor.superadmin).is_false());
        sharedRecursive.select({ Group::column<"id">("child").to_expr(), ruvia::db_expr::table_column("shared", kAccessRankColumn) })
            .from(Group::table_name(), "child")
            .join(ruvia::db_join_type::inner, "shared_group_access", "shared", ruvia::db_expr::binary(ruvia::db_expr::table_column("shared", "group_id"), Op::equal, Group::column<"parent_id">("child").to_expr()))
            .where(Group::column<"deleted_at">("child").is_null());
        shared.combine(ruvia::db_set_operation::union_, sharedRecursive);

        const std::array<ruvia::borrowed_text, 2> sourceColumns1{ { "group_id", "access_rank" } };
        target.with("shared_group_access", shared, { .recursive_ = true, .columns_ = sourceColumns1 });

        ruvia::db_query groupAccess;
        groupAccess.select({ ruvia::db_expr::column("group_id"), ruvia::db_expr::aggregate("max", { ruvia::db_expr::column(kAccessRankColumn) }).as("access_rank") })
            .from("shared_group_access")
            .group_by({ ruvia::db_expr::column("group_id") });
        target.with("group_access", groupAccess);

        ruvia::db_query deviceAccess;
        deviceAccess
            .select({ Grant::column<"resource_id">("access_grant").to_expr().as("device_id"), ruvia::db_expr::aggregate("max", { accessLevelRank(Grant::column<"actions">("access_grant").to_expr()) }).as("access_rank") })
            .from(Grant::table_name(), "access_grant")
            .join(ruvia::db_join_type::left, Dept::table_name(), "grant_dept", Grant::column<"subject_type">("access_grant").to_expr() == ruvia::db_expr::value("dept") && Dept::column<"id">("grant_dept").to_expr() == Grant::column<"subject_id">("access_grant").to_expr() && Dept::column<"deleted_at">("grant_dept").is_null())
            .where((Grant::column<"resource_type">("access_grant").to_expr() == ruvia::db_expr::value("device")) && subjectGrantPredicate(actor, "access_grant", "grant_dept").is_true() && sql::boolean(actor.superadmin).is_false())
            .group_by({ Grant::column<"resource_id">("access_grant").to_expr() });
        target.with("device_access", deviceAccess);

        ruvia::db_query scoped;
        const auto owned = ruvia::db_expr::binary(ruvia::db_expr::binary(sql::boolean(actor.superadmin), Op::or_, ruvia::db_expr::binary(Device::column<"created_by">("source").to_expr(), Op::equal, sql::uuid(actor.userId))), Op::equal, sql::boolean(true));
        const auto inherited = ruvia::db_expr::greatest({ ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("device_access", kAccessRankColumn), sql::integer(0) }), ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("group_access", kAccessRankColumn), sql::integer(0) }) });
        scoped.select({ Device::column<"id">("source").to_expr(), Device::column<"name">("source").to_expr(), Device::column<"link_id">("source").to_expr(), Device::column<"protocol_config_id">("source").to_expr(), Device::column<"group_id">("source").to_expr(), Device::column<"status">("source").to_expr(), Device::column<"protocol_params">("source").to_expr(), Device::column<"remark">("source").to_expr(), Device::column<"created_by">("source").to_expr(), Device::column<"created_at">("source").to_expr(), Device::column<"updated_at">("source").to_expr(), Device::column<"deleted_at">("source").to_expr(), Device::column<"protocol_address">("source").to_expr(), Device::column<"debug_enabled">("source").to_expr(), ruvia::db_expr::case_when({ { owned, sql::integer(4) } }, inherited) })
            .from(Device::table_name(), "source")
            .join(ruvia::db_join_type::left, "device_access", "device_access", ruvia::db_expr::binary(ruvia::db_expr::table_column("device_access", "device_id"), Op::equal, sql::text(Device::column<"id">("source").to_expr())))
            .join(ruvia::db_join_type::left, "group_access", "group_access", ruvia::db_expr::binary(ruvia::db_expr::table_column("group_access", "group_id"), Op::equal, Device::column<"group_id">("source").to_expr()))
            .where(Device::column<"deleted_at">("source").is_null());

        const std::array<ruvia::borrowed_text, 15> sourceColumns2{ { "id", "name", "link_id", "protocol_config_id", "group_id", "status", "protocol_params", "remark", "created_by", "created_at", "updated_at", "deleted_at", "protocol_address", "debug_enabled", "access_rank" } };
        target.with("scoped_device", scoped, { .columns_ = sourceColumns2 });
    }

    static void addVisibleGroupsCtes(auto& target, const DeviceActor& actor) {
        using Grant = service::auth::entities::ResourceGrantEntity;
        using Dept = service::dept::entities::DeptEntity;
        using Group = service::device::entities::DeviceGroupEntity;
        using Device = service::device::entities::DeviceEntity;
        using Op = ruvia::db_binary_operator;

        addScopedDevicesCtes(target, actor);
        ruvia::db_query shared;
        ruvia::db_query sharedRecursive;
        shared.select(Group::column<"id">("granted_group").to_expr())
            .from(Grant::table_name(), "access_grant")
            .join(ruvia::db_join_type::inner, Group::table_name(), "granted_group", sql::andAll(sql::text(Group::column<"id">("granted_group").to_expr()) == Grant::column<"resource_id">("access_grant").to_expr(), Group::column<"deleted_at">("granted_group").is_null()))
            .join(ruvia::db_join_type::left, Dept::table_name(), "grant_dept", Grant::column<"subject_type">("access_grant").to_expr() == ruvia::db_expr::value("dept") && Dept::column<"id">("grant_dept").to_expr() == Grant::column<"subject_id">("access_grant").to_expr() && Dept::column<"deleted_at">("grant_dept").is_null())
            .where((Grant::column<"resource_type">("access_grant").to_expr() == ruvia::db_expr::value("device_group")) && subjectGrantPredicate(actor, "access_grant", "grant_dept").is_true());
        sharedRecursive.select(Group::column<"id">("child").to_expr())
            .from(Group::table_name(), "child")
            .join(ruvia::db_join_type::inner, "shared_group_tree", "parent", ruvia::db_expr::binary(ruvia::db_expr::table_column("parent", "id"), Op::equal, Group::column<"parent_id">("child").to_expr()))
            .where(Group::column<"deleted_at">("child").is_null());
        shared.combine(ruvia::db_set_operation::union_, sharedRecursive);

        const std::array<ruvia::borrowed_text, 1> sourceColumns3{ { "id" } };
        target.with("shared_group_tree", shared, { .recursive_ = true, .columns_ = sourceColumns3 });

        ruvia::db_query scopedGroups;
        scopedGroups.select(Device::column<"group_id">("scoped").to_expr())
            .from("scoped_device", "scoped")
            .where((ruvia::db_expr::table_column("scoped", kAccessRankColumn) > sql::integer(0)) && Device::column<"group_id">("scoped").is_not_null());
        ruvia::db_query ownedGroups;
        ownedGroups.select(Group::column<"id">("owned").to_expr())
            .from(Group::table_name(), "owned")
            .where(Group::column<"deleted_at">("owned").is_null() && (ruvia::db_expr::binary(sql::boolean(actor.superadmin), Op::or_, ruvia::db_expr::binary(Group::column<"created_by">("owned").to_expr(), Op::equal, sql::uuid(actor.userId))) == sql::boolean(true)));
        ruvia::db_query sharedGroups;
        sharedGroups.select(ruvia::db_expr::table_column("shared", "id"))
            .from("shared_group_tree", "shared");
        scopedGroups.combine(ruvia::db_set_operation::union_, ownedGroups)
            .combine(ruvia::db_set_operation::union_, sharedGroups);

        ruvia::db_query parents;
        parents.select(Group::column<"parent_id">("parent").to_expr())
            .from(Group::table_name(), "parent")
            .join(ruvia::db_join_type::inner, "visible_group", "visible", ruvia::db_expr::binary(ruvia::db_expr::table_column("visible", "id"), Op::equal, Group::column<"id">("parent").to_expr()))
            .where(Group::column<"parent_id">("parent").is_not_null() && Group::column<"deleted_at">("parent").is_null());
        scopedGroups.combine(ruvia::db_set_operation::union_, parents);

        const std::array<ruvia::borrowed_text, 1> sourceColumns4{ { "id" } };
        target.with("visible_group", scopedGroups, { .recursive_ = true, .columns_ = sourceColumns4 });
    }

    static ruvia::db_expr accessLevelRank(const ruvia::db_expr& level);

    static ruvia::db_expr remoteControlEnabled(const ruvia::db_expr& params);

    static DeviceAccessCapabilities capabilities(const DeviceActor& actor, DeviceAccessLevel level, bool remoteControl);

    static DeviceAccessLevel rank(std::string_view value);
    static DeviceAccessLevel rank(std::int64_t parsed);

  private:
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
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("d");
        DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
        selectItemColumns(queryBuilder);

        queryBuilder.from_cte("scoped_device").template join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"id">()) == ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"link_id">())).template join<service::edge_node::entities::EdgeNodeEntity>(ruvia::db_join_type::left, "en", ruvia::db_expr::table_column("en", service::edge_node::entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">())).template join<service::device::entities::DeviceModelEntity>(ruvia::db_join_type::inner, "p", ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"device_id">()) == ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">())).where(ruvia::db_expr::table_column("d", kAccessRankColumn) > sql::integer(0)).order_by(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"group_id">()), ruvia::order_direction::asc, ruvia::db_nulls_order::last).add_order_by(sortOrderExpression(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"protocol_params">()))).add_order_by(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"created_at">())).add_order_by(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()));
        if (onlyIds) {
            restrictIds(queryBuilder, ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()), ids);
        }
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceItemDto> items{};
        std::map<std::string, DeviceItemDto*, std::less<>> itemsById;
        for (const auto& row : rows) {
            auto& item = items.emplace_back();
            fillItem(item, row, actor);
            itemsById.emplace(row[0].template as<std::string>().value_or(std::string{}), &item);
        }
        co_await fillLatest(c, itemsById);
        result.template set<"list">(std::move(items)).template set<"total">(static_cast<std::int64_t>(rows.size()));
        co_return result;
    }

    template <typename Context>
    ruvia::task<DeviceRealtimePageDto> realtime(Context& c, const std::vector<std::string>* onlyIds = nullptr, bool onlyEnabled = false) {
        DeviceRealtimePageDto result{};
        const auto ids = onlyIds ? validIds(*onlyIds) : std::vector<std::string>{};
        if (onlyIds && ids.empty()) {
            result.template set<"list">(ruvia::boxed_array<DeviceRealtimeDto>{}).template set<"total">(0);
            co_return result;
        }
        const auto actor = co_await DeviceAccessService::instance().actor(c, c.userId);
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("d");
        DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
        const auto executionIsEdge = ruvia::db_expr::binary(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"execution">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("edge"));

        queryBuilder.select({ { "id", sql::text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">())) }, { "protocol_params", ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"protocol_params">()), "device_code") }, { "value2", DeviceAccessService::remoteControlEnabled(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"protocol_params">())) }, { "value3", ruvia::db_expr::table_column("d", kAccessRankColumn) }, { "edge_node_id", ruvia::db_expr::case_when({ { executionIsEdge, sql::text(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">())) } }) }, { "endpoint", ruvia::db_expr::case_when({ { executionIsEdge, ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"endpoint">()), "transport") } }) } }).from_cte("scoped_device").template join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"id">()) == ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"link_id">())).where(ruvia::db_expr::table_column("d", kAccessRankColumn) > sql::integer(0)).order_by(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()));
        if (onlyIds) {
            restrictIds(queryBuilder, ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()), ids);
        }
        if (onlyEnabled) {
            const auto status = ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"status">());
            queryBuilder.and_where(status == ruvia::db_expr::value("enabled"));
        }
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceRealtimeDto> items{};
        std::map<std::string, DeviceRealtimeDto*, std::less<>> itemsById;
        for (const auto& row : rows) {
            const auto capabilities = DeviceAccessService::capabilities(
                actor,
                DeviceAccessService::rank(row[3].template as<std::int64_t>().value_or(0)),
                row[2].template as<bool>().value_or(false)
            );
            auto& item = items.emplace_back();
            item.template set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"deviceCode">(row[1].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"connected">(false)
                .template set<"connectionState">("disconnected")
                .template set<"runtimeState">("offline")
                .template set<"elements">(ruvia::boxed_array<DeviceElementDto>{})
                .template set<"canEdit">(capabilities.canEdit)
                .template set<"canDelete">(capabilities.canDelete)
                .template set<"canShare">(capabilities.canShare)
                .template set<"canCommand">(capabilities.canCommand)
                .template set<"accessLevel">(capabilities.accessLevel);
            if (!row[4].is_null()) {
                item.template set<"edgeNodeId">(row[4].template as<std::string_view>().value_or(std::string_view{}));
            }
            if (!row[5].is_null()) {
                item.template set<"edgeTransport">(row[5].template as<std::string_view>().value_or(std::string_view{}));
            }
            itemsById.emplace(row[0].template as<std::string>().value_or(std::string{}), &item);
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
        auto queryBuilder = db(c).template repository<Device>().query_builder("d");
        std::vector<ruvia::db_expr> conditions;
        if (!links.empty()) {
            conditions.push_back(ruvia::db_expr::binary(ruvia::db_expr::table_column("d", Device::column_name<"link_id">()), ruvia::db_binary_operator::in, uuidList(links)));
        }
        if (!protocols.empty()) {
            conditions.push_back(ruvia::db_expr::binary(ruvia::db_expr::table_column("d", Device::column_name<"protocol_config_id">()), ruvia::db_binary_operator::in, uuidList(protocols)));
        }
        if (!nodes.empty()) {
            conditions.push_back(ruvia::db_expr::binary(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">()), ruvia::db_binary_operator::in, uuidList(nodes)));
        }
        if (!groups.empty()) {
            ruvia::db_query roots;
            roots.select(ruvia::db_expr::table_column("root", Group::column_name<"id">()))
                .from(Group::table_name(), "root")
                .where(ruvia::db_expr::binary(ruvia::db_expr::table_column("root", Group::column_name<"id">()), ruvia::db_binary_operator::in, uuidList(groups)).is_true());
            ruvia::db_query children;
            children.select(ruvia::db_expr::table_column("child", Group::column_name<"id">()))
                .from(Group::table_name(), "child")
                .join(ruvia::db_join_type::inner, "changed_group", "parent", ruvia::db_expr::binary(ruvia::db_expr::table_column("parent", "id"), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("child", Group::column_name<"parent_id">())));
            roots.combine(ruvia::db_set_operation::union_, children);

            const std::array<ruvia::borrowed_text, 1> sourceColumns5{ { "id" } };
            queryBuilder.with("changed_group", roots, { .recursive_ = true, .columns_ = sourceColumns5 });
            ruvia::db_query subtree;
            subtree.select(ruvia::db_expr::column("id")).from("changed_group");
            conditions.push_back(ruvia::db_expr::binary(ruvia::db_expr::table_column("d", Device::column_name<"group_id">()), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(subtree)));
        }
        auto matches = conditions.front();
        for (std::size_t index = 1; index < conditions.size(); ++index) {
            matches = ruvia::db_expr::binary(matches, ruvia::db_binary_operator::or_, conditions[index]);
        }
        queryBuilder.select({ { "id", sql::text(ruvia::db_expr::table_column("d", Device::column_name<"id">())) } }).template join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"id">()) == ruvia::db_expr::table_column("d", Device::column_name<"link_id">())).where(ruvia::db_expr::table_column("d", Device::column_name<"deleted_at">()).is_null() && matches.is_true());
        const auto rows = co_await queryBuilder.get_raw_many();
        result.reserve(rows.size());
        for (const auto& row : rows) {
            result.emplace_back(row[0].template as<std::string_view>().value_or(std::string_view{}));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<DeviceItemDto> detail(Context& c, std::string_view id) {
        return loadDetail(c, id);
    }

    ruvia::task<ruvia::boxed_array<ModbusPoint>> modbusPoints(service::middleware::RequestContext& c, std::string_view id);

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
            const auto rows = co_await historyQuery(db(c), id, start, end, page).get_raw_many();
            if (!rows.empty()) {
                payload = std::string{ rows.front()[0].template as<std::string_view>().value_or(std::string_view{}) };
                total = rows.front()[1].template as<std::int64_t>().value_or(0);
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
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("scoped_device");
        DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);

        queryBuilder.select({ { "id", sql::text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">())) }, { "name", ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()) }, { "protocol_params", ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">()), "device_code") }, { "value3", DeviceAccessService::remoteControlEnabled(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">())) }, { "value4", ruvia::db_expr::column(kAccessRankColumn) } }).from_cte("scoped_device").where((ruvia::db_expr::column(kAccessRankColumn) > sql::integer(0)) && (ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"status">()) == ruvia::db_expr::value("enabled"))).order_by(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()));
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceOptionDto> result{};
        for (const auto& row : rows) {
            const auto capabilities = DeviceAccessService::capabilities(
                actor,
                DeviceAccessService::rank(row[4].template as<std::int64_t>().value_or(0)),
                row[3].template as<bool>().value_or(false)
            );
            auto& item = result.emplace_back();
            item.template set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"name">(row[1].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"deviceCode">(row[2].template as<std::string_view>().value_or(std::string_view{}))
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
        const std::string deviceCode(input.template get<"deviceCode">().view());
        const auto [id, edgeNodeId] = co_await db(c).in_transaction([this, &c, &input, &deviceCode](ruvia::db_transaction& transaction) -> ruvia::task<std::pair<std::string, std::string>> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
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
            auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
            const std::string name(body.template get<"name">().view());
            const std::string linkId = resolvedLinkId;
            auto channelQueryBuilder = transaction.template repository<service::link::entities::LinkEntity>().query_builder();
            channelQueryBuilder.select({ { "edge_node_id", ruvia::db_expr::coalesce({ sql::text(ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"edge_node_id">())), ruvia::db_expr::value("") }) }, { "protocol", service::link::entities::LinkEntity::column<"protocol">().to_expr() } }).where((ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"id">()) == sql::uuid(linkId)) && ruvia::db_expr::column(service::link::entities::LinkEntity::column_name<"deleted_at">()).is_null());
            const auto channel = co_await channelQueryBuilder.get_raw_many();
            if (channel.empty()) {
                service::common::fail(18003, "通道不存在", 400);
            }
            std::string edgeNodeId(channel.front()[0].template as<std::string_view>().value_or(""));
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

            const auto jsonb = [&](std::string_view value) {
                return ruvia::db_expr::value(value).cast(ruvia::db_data_type::jsonb);
            };
            const auto emptyPacket = jsonb(R"({"mode":"OFF"})");
            auto protocolParams = ruvia::pg_expr::jsonb_strip_nulls(ruvia::pg_expr::jsonb_build_object({ sql::text("device_code"), sql::text(ruvia::db_expr::value(deviceCode)), sql::text("target_id"), ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(targetId)), ruvia::db_expr::value("")), sql::text("online_timeout"), ruvia::db_expr::value(onlineTimeout).cast(ruvia::db_data_type::integer), sql::text("remote_control"), ruvia::db_expr::value(remoteControl == "true").cast(ruvia::db_data_type::boolean), sql::text("modbus_mode"), ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(modbusMode)), ruvia::db_expr::value("")), sql::text("slave_id"), ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(slaveId)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::integer), sql::text("timezone"), sql::text(ruvia::db_expr::value(timezone)), sql::text("heartbeat"), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(heartbeat)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::jsonb), emptyPacket }), sql::text("registration"), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(registration)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::jsonb), emptyPacket }) }));
            protocolParams = ruvia::pg_expr::json_concat(protocolParams, ruvia::pg_expr::jsonb_build_object({ sql::text("parameters"), jsonb(body.template get<"parameters">() ? body.template get<"parameters">()->view() : "{}") }));
            if (body.template get<"sortOrder">()) {
                protocolParams = ruvia::pg_expr::json_concat(protocolParams, ruvia::pg_expr::jsonb_build_object({ sql::text("sort_order"), ruvia::db_expr::value(static_cast<std::int64_t>(*body.template get<"sortOrder">())).cast(ruvia::db_data_type::integer) }));
            }
            const std::array<std::string_view, 9> insertColumns{ service::device::entities::DeviceEntity::column_name<"id">(), service::device::entities::DeviceEntity::column_name<"name">(), service::device::entities::DeviceEntity::column_name<"link_id">(), service::device::entities::DeviceEntity::column_name<"protocol_config_id">(), service::device::entities::DeviceEntity::column_name<"group_id">(), service::device::entities::DeviceEntity::column_name<"status">(), service::device::entities::DeviceEntity::column_name<"protocol_params">(), service::device::entities::DeviceEntity::column_name<"remark">(), service::device::entities::DeviceEntity::column_name<"created_by">() };
            auto insertBuilder = transaction.template repository<service::device::entities::DeviceEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ sql::uuid(id), ruvia::db_expr::value(name), sql::uuid(linkId), sql::uuid(protocolConfigId), sql::nullableUuid(groupId), ruvia::db_expr::value(status), protocolParams, ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(remark)), ruvia::db_expr::value("")), sql::uuid(c.userId) });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
            if (channel.front()[1].template as<std::string_view>().value_or("") == "ExternalIO") {
                DeviceExternalIoBody io{};
                io.set<"protocolConfigId">(protocolConfigId);
                validateStandaloneIo(body, protocolConfigId);
                co_await saveExternalIo(c, transaction, id, linkId, protocolConfigId, io);
            } else if (body.template get<"externalIo">()) {
                co_await saveExternalIo(c, transaction, id, linkId, protocolConfigId, *body.template get<"externalIo">());
            }
            co_await requireEdgeDerivedFunctions(transaction, id);
            co_await service::auth::ResourceAcl::grantCreatorManage(
                transaction,
                c.template worker_state<service::common::UuidV7State>(),
                c.userId,
                "device",
                id
            );
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "created", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
            co_return std::pair{ std::move(id), std::move(edgeNodeId) };
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        try {
            co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
                .initializeDevice(service::common::connectionContext(c), id, deviceCode);
        } catch (const std::exception& error) {
            // PostgreSQL is authoritative; startup hydration or the first report repairs Redis.
            LOG_WARN << "device telemetry initialize failed: device=" << id << " error=" << error.what();
        }
        if (!edgeNodeId.empty()) {
            (void)co_await service::edge_node::EdgeService::queueSnapshot(c, edgeNodeId, c.userId);
        }
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceDebugAcquisitionDto>> debugPackets(Context& c, std::string_view id) {
        (void)co_await DeviceAccessService::instance().require(c, id, DeviceAccessLevel::owner, c.userId);
        co_await touchDebug(redis(c), id);
        co_return co_await service::link::LinkService::readDebugPackets<DeviceDebugAcquisitionDto, DeviceDebugPacketDto>(
            c,
            service::message::packet_log::deviceIndexKey(id)
        );
    }

    template <typename Context>
    ruvia::task<void> setDebug(Context& c, std::string_view id, bool enabled) {
        (void)co_await DeviceAccessService::instance().require(c, id, DeviceAccessLevel::owner, c.userId);
        co_await db(c).in_transaction([&c, id, enabled](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            auto queryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().update_builder();
            queryBuilder.set(service::device::entities::DeviceEntity::column<"debug_enabled">().set(enabled)).set(service::device::entities::DeviceEntity::column<"updated_at">().set_now()).where(service::device::entities::DeviceEntity::column<"id">() == id && service::device::entities::DeviceEntity::column<"deleted_at">().is_null());
            (void)co_await queryBuilder.execute();
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        if (enabled) {
            co_await touchDebug(redis(c), id);
            service::link::DebugIdle::watch(
                c.template worker_state<ruvia::web_worker_ref>(),
                debugIdleKeys(id),
                std::string(id),
                [](ruvia::web_worker_context& ctx, std::string_view deviceId) -> ruvia::task<void> {
                    return DeviceService::instance().disableExpiredDebug(ctx, deviceId);
                }
            );
        } else {
            co_await service::link::DebugIdle::clear(redis(c), debugIdleKeys(id));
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
            if (!ruvia::uuid::try_parse(id) || !seen.emplace(id).second) {
                service::common::fail(18002, "设备排序列表包含无效或重复的设备 ID", 400);
            }
            ids.emplace_back(id);
        }
        (void)co_await DeviceAccessService::instance().requireAll(c, ids, DeviceAccessLevel::owner, c.userId);
        co_await db(c).in_transaction([&body, &ids](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            if (body.template is_present<"groupId">() && body.template get<"groupId">() &&
                !body.template get<"groupId">()->view().empty()) {
                auto groupBuilder = transaction.template repository<service::device::entities::DeviceGroupEntity>().query_builder();
                groupBuilder.select({ { "value0", sql::integer(1) } })
                    .where((ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(body.template get<"groupId">()->view())) && ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
                if ((co_await groupBuilder.get_raw_many()).empty()) {
                    service::common::fail(18003, "设备分组不存在", 400);
                }
            }
            if (!ids.empty()) {
                const bool updateGroup = body.template is_present<"groupId">();
                const std::string_view groupId =
                    (updateGroup && body.template get<"groupId">()) ? body.template get<"groupId">()->view() : std::string_view{};
                std::vector<ruvia::db_case_branch> branches;
                branches.reserve(ids.size());
                for (std::size_t index = 0; index < ids.size(); ++index) {
                    branches.push_back({ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(ids[index]), ruvia::db_expr::value(static_cast<std::int64_t>(index)).cast(ruvia::db_data_type::big_int) });
                }
                auto updateBuilder = transaction.template repository<service::device::entities::DeviceEntity>().update_builder();
                const auto params = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">());
                const auto sortOrderExpr = ruvia::db_expr::case_when(branches);
                const auto nextParams = ruvia::pg_expr::jsonb_set(params, { "sort_order" }, ruvia::db_expr::call("to_jsonb", { sortOrderExpr }));
                updateBuilder.set(service::device::entities::DeviceEntity::column<"protocol_params">().set(nextParams))
                    .set(service::device::entities::DeviceEntity::column<"updated_at">().set_now());
                if (updateGroup) {
                    updateBuilder.set(service::device::entities::DeviceEntity::column<"group_id">().set(sql::nullableUuid(groupId)));
                }
                updateBuilder.where(ruvia::db_expr::binary(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()), ruvia::db_binary_operator::in, uuidList(ids)).is_true() && ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null());
                (void)co_await updateBuilder.execute();
            }
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> disableExpiredDebug(Context& c, std::string_view id) {
        if (co_await service::link::DebugIdle::leased(redis(c), debugIdleKeys(id))) {
            co_return;
        }
        auto lookupBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("d");
        lookupBuilder.select({ { "debug_enabled", ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"debug_enabled">()) }, { "created_by", ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"created_by">()) }, { "edge_node_id", ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">()).cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) } }).template join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"id">()) == ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"link_id">())).where((ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null());
        const auto rows = co_await lookupBuilder.get_raw_many();
        if (rows.empty() || !rows.front()[0].template as<bool>().value_or(false)) {
            co_return;
        }
        const auto actor = rows.front()[1].template as<std::string>().value_or(std::string{});
        const auto edgeNodeId = rows.front()[2].template as<std::string>().value_or(std::string{});
        co_await db(c).in_transaction([&c, id](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            auto queryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().update_builder();
            queryBuilder.set(service::device::entities::DeviceEntity::column<"debug_enabled">().set(false)).set(service::device::entities::DeviceEntity::column<"updated_at">().set_now()).where(service::device::entities::DeviceEntity::column<"id">() == id && service::device::entities::DeviceEntity::column<"deleted_at">().is_null());
            (void)co_await queryBuilder.execute();
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "updated", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        if (!edgeNodeId.empty() && ruvia::uuid::try_parse(actor)) {
            (void)co_await service::edge_node::EdgeService::queueSnapshot(c, edgeNodeId, actor);
        }
    }

    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const UpdateDeviceBody& input) {
        const auto& body = input;
        (void)co_await DeviceAccessService::instance().require(c, id, DeviceAccessLevel::owner, c.userId);
        auto currentQueryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("d");
        currentQueryBuilder.select({ { "link_id", sql::text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"link_id">())) }, { "edge_node_id", ruvia::db_expr::coalesce({ sql::text(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">())), ruvia::db_expr::value("") }) }, { "protocol_config_id", sql::text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"protocol_config_id">())) }, { "protocol_params", ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"protocol_params">()), "device_code") }, { "execution", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"execution">()) }, { "status", sql::text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"status">())) } }).template join<service::link::entities::LinkEntity>(ruvia::db_join_type::inner, "l", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"id">()) == ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"link_id">())).where((ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null());
        const auto rows = co_await currentQueryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        const auto currentEdgeNodeId = rows.front()[1].template as<std::string_view>().value_or("");
        const auto targetEdgeNodeId = co_await db(c).in_transaction([this, &c, id, &body, &rows](ruvia::db_transaction& transaction) -> ruvia::task<std::string> {
            std::string resolvedLinkId = str(body.template get<"linkId">());
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            co_await lockConnectionNodes(c, transaction, rows.front()[1].template as<std::string_view>().value_or(""), body.template get<"edgeConnection">() ? str(body.template get<"edgeConnection">()->template get<"edgeNodeId">()) : std::string{});
            if (body.template get<"edgeConnection">()) {
                if (!resolvedLinkId.empty()) {
                    service::common::fail(18002, "本地链路和边缘连接不能同时配置", 400);
                }
                const auto endpointId = co_await service::link::LinkService::instance().configureDeviceEndpoint(c, transaction, *body.template get<"edgeConnection">(), id);
                resolvedLinkId = endpointId;
            }
            const std::string validationLink = resolvedLinkId.empty() ? rows.front()[0].template as<std::string>().value_or(std::string{}) : resolvedLinkId;
            co_await validate(c, transaction, validationLink, body, false, rows.front()[2].template as<std::string_view>().value_or(""));

            const auto& current = rows.front();
            const std::string currentLinkId(
                current[0].template as<std::string_view>().value_or(std::string_view{})
            );
            const std::string currentProtocolConfigId(
                current[2].template as<std::string_view>().value_or(std::string_view{})
            );
            const std::string currentExecution(
                current[4].template as<std::string_view>().value_or(std::string_view{})
            );
            const std::string requestedLinkId = resolvedLinkId;
            const std::string targetLinkId = requestedLinkId.empty() ? currentLinkId : requestedLinkId;
            const std::string targetProtocolConfigId = body.template get<"protocolConfigId">() ? str(body.template get<"protocolConfigId">()) : currentProtocolConfigId;
            auto targetQueryBuilder = transaction.template repository<service::link::entities::LinkEntity>().query_builder("l");
            targetQueryBuilder.select({ { "edge_node_id", ruvia::db_expr::coalesce({ sql::text(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">())), ruvia::db_expr::value("") }) }, { "protocol", service::link::entities::LinkEntity::column<"protocol">().with_alias("l").to_expr() } }).template join<service::protocol::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "p", ruvia::db_expr::table_column("p", service::protocol::entities::ProtocolConfigEntity::column_name<"protocol">()) == ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"protocol">())).where((ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"id">()) == sql::uuid(targetLinkId)) && (ruvia::db_expr::table_column("p", service::protocol::entities::ProtocolConfigEntity::column_name<"id">()) == sql::uuid(targetProtocolConfigId)) && ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"deleted_at">()).is_null() && ruvia::db_expr::table_column("p", service::protocol::entities::ProtocolConfigEntity::column_name<"deleted_at">()).is_null());
            const auto target = co_await targetQueryBuilder.get_raw_many();
            if (target.empty()) {
                service::common::fail(18003, "通道或设备类型不存在，或协议不一致", 400);
            }
            std::string targetEdgeNodeId(target.front()[0].template as<std::string_view>().value_or(""));
            const bool targetEdge = !targetEdgeNodeId.empty();
            const bool connectionChanged = targetLinkId != currentLinkId || targetProtocolConfigId != currentProtocolConfigId;
            auto externalIo = co_await loadExternalIo(transaction, id);
            const DeviceExternalIoBody* ioConfiguration = externalIo ? &*externalIo : nullptr;
            const bool standaloneIo = target.front()[1].template as<std::string_view>().value_or("") == "ExternalIO";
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

            auto updateBuilder = transaction.template repository<service::device::entities::DeviceEntity>().update_builder();

            bool changed = false;
            const auto assign = [&](std::string_view column, const ruvia::db_expr& value) {
                updateBuilder.set(ruvia::db_assignment{ column, value });
                changed = true;
            };
            if (body.template get<"name">()) {
                assign("name", ruvia::db_expr::value(body.template get<"name">()->view()));
            }
            if (targetLinkId != currentLinkId) {
                assign("link_id", sql::uuid(targetLinkId));
            }
            if (body.template get<"protocolConfigId">()) {
                assign("protocol_config_id", sql::uuid(targetProtocolConfigId));
            }
            if (body.template get<"groupId">()) {
                assign("group_id", sql::nullableUuid(body.template get<"groupId">()->view()));
            }
            if (body.template get<"status">()) {
                assign("status", ruvia::db_expr::value(body.template get<"status">()->view()));
            }
            auto protocolParams = ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">());
            const auto jsonValue = [&](std::string_view key, const ruvia::db_expr& value) {
                protocolParams = ruvia::pg_expr::jsonb_set(protocolParams, { key }, ruvia::db_expr::call("to_jsonb", { value }));
                changed = true;
            };
            const auto jsonDocument = [&](std::string_view key, std::string_view value) {
                protocolParams = ruvia::pg_expr::jsonb_set(protocolParams, { key }, ruvia::db_expr::value(value).cast(ruvia::db_data_type::jsonb));
                changed = true;
            };
            if (body.template get<"parameters">()) {
                jsonDocument("parameters", body.template get<"parameters">()->view());
            }
            if (body.template get<"deviceCode">()) {
                jsonValue("device_code", sql::text(ruvia::db_expr::value(body.template get<"deviceCode">()->view())));
            }
            if (body.template get<"targetId">()) {
                jsonValue("target_id", sql::text(ruvia::db_expr::value(body.template get<"targetId">()->view())));
            } else if (connectionChanged) {
                protocolParams = ruvia::pg_expr::json_delete(protocolParams, "target_id");
                changed = true;
            }
            if (body.template get<"onlineTimeout">()) {
                jsonValue("online_timeout", ruvia::db_expr::value(static_cast<std::int64_t>(*body.template get<"onlineTimeout">())).cast(ruvia::db_data_type::big_int));
            }
            if (body.template get<"remoteControl">()) {
                jsonValue("remote_control", ruvia::db_expr::value(static_cast<bool>(*body.template get<"remoteControl">())).cast(ruvia::db_data_type::boolean));
            }
            if (body.template get<"modbusMode">()) {
                jsonValue("modbus_mode", sql::text(ruvia::db_expr::value(body.template get<"modbusMode">()->view())));
            }
            if (body.template get<"slaveId">()) {
                jsonValue("slave_id", ruvia::db_expr::value(static_cast<std::int64_t>(*body.template get<"slaveId">())).cast(ruvia::db_data_type::big_int));
            }
            if (body.template get<"timezone">()) {
                jsonValue("timezone", sql::text(ruvia::db_expr::value(body.template get<"timezone">()->view())));
            }
            if (body.template get<"sortOrder">()) {
                jsonValue("sort_order", ruvia::db_expr::value(static_cast<std::int64_t>(*body.template get<"sortOrder">())).cast(ruvia::db_data_type::big_int));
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
                assign("remark", ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(body.template get<"remark">()->view())), ruvia::db_expr::value("")));
            }

            if (changed) {
                assign("updated_at", ruvia::db_expr::now());
                updateBuilder.where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(id));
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
            co_return targetEdgeNodeId;
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        try {
            co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
                .projectDevice(service::common::connectionContext(c), id);
        } catch (const std::exception& error) {
            // PostgreSQL remains authoritative; startup hydration repairs Redis read models.
            LOG_WARN << "device telemetry project failed: device=" << id << " error=" << error.what();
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
        auto currentQueryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("d");
        currentQueryBuilder.select({ { "protocol_params", ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"protocol_params">()), "device_code") }, { "edge_node_id", ruvia::db_expr::coalesce({ sql::text(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">())), ruvia::db_expr::value("") }) }, { "link_id", sql::text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"link_id">())) }, { "execution", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"execution">()) } }).template join<service::link::entities::LinkEntity>(ruvia::db_join_type::inner, "l", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"id">()) == ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"link_id">())).where((ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null());
        const auto rows = co_await currentQueryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        co_await db(c).in_transaction([this, &c, id, &rows](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            co_await lockConnectionNodes(c, transaction, rows.front()[1].template as<std::string_view>().value_or(""), {});
            auto removeQueryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().update_builder();
            removeQueryBuilder.set(service::device::entities::DeviceEntity::column<"deleted_at">().set_now()).set(service::device::entities::DeviceEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(id));
            (void)co_await removeQueryBuilder.execute();
            co_await service::system::OutboxService::enqueueConfigEvent(transaction, "device", "deleted", id, service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>()));
            if (!rows.front()[1].template as<std::string_view>().value_or("").empty()) {
                co_await service::link::LinkService::instance().retireUnusedDeviceEndpoint(c, transaction, rows.front()[2].template as<std::string_view>().value_or(""));
            }
        });
        co_await service::system::OutboxService::notifyCommitted(c);
        try {
            co_await service::common::requirePort<service::common::TelemetryPort>(c, "Telemetry port is not registered")
                .eraseDevice(service::common::connectionContext(c), id);
        } catch (const std::exception& error) {
            // The next startup hydration removes stale Redis state for deleted devices.
            LOG_WARN << "device telemetry erase failed: device=" << id << " error=" << error.what();
        }
        if (!rows.front()[1].template as<std::string_view>().value_or(std::string_view{}).empty()) {
            (void)co_await service::edge_node::EdgeService::queueSnapshot(
                c,
                rows.front()[1].template as<std::string_view>().value_or(std::string_view{}),
                c.userId
            );
        }
    }

    // ===== 设备分组（合并入同一 DeviceService 类）=====

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceGroupItemDto>> listGroups(Context& c) {
        const auto actor = co_await DeviceAccessService::instance().actor(c, c.userId);
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceGroupEntity>().query_builder("g");
        DeviceAccessService::addVisibleGroupsCtes(queryBuilder, actor);
        ruvia::db_query visible;
        visible.select(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">())).from("visible_group");
        ruvia::db_query count;
        count.select(ruvia::db_expr::count())
            .from("scoped_device", "scoped")
            .where((ruvia::db_expr::table_column("scoped", service::device::entities::DeviceEntity::column_name<"group_id">()) == ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"id">())) && (ruvia::db_expr::table_column("scoped", kAccessRankColumn) > sql::integer(0)));

        queryBuilder.select({ { "id", sql::text(ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"id">())) }, { "name", ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"name">()) }, { "parent_id", ruvia::db_expr::coalesce({ sql::text(ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"parent_id">())), ruvia::db_expr::value("") }) }, { "status", ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"status">()) }, { "sort_order", ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"sort_order">()) }, { "remark", ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"remark">()), ruvia::db_expr::value("") }) }, { "value6", ruvia::db_expr::subquery(count) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"created_at">()) }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"updated_at">()) }) }, { "created_by", sql::text(ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"created_by">())) } }).where(ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null() && ruvia::db_expr::binary(ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_binary_operator::in, ruvia::db_expr::subquery(visible)).is_true()).order_by(ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"sort_order">())).add_order_by(ruvia::db_expr::table_column("g", service::device::entities::DeviceGroupEntity::column_name<"id">()));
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
        co_await db(c).in_transaction([&c, &id, &name, &parentId, &status, sortOrder, &remark](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            const std::array<std::string_view, 7> insertColumns{ service::device::entities::DeviceGroupEntity::column_name<"id">(), service::device::entities::DeviceGroupEntity::column_name<"name">(), service::device::entities::DeviceGroupEntity::column_name<"parent_id">(), service::device::entities::DeviceGroupEntity::column_name<"status">(), service::device::entities::DeviceGroupEntity::column_name<"sort_order">(), service::device::entities::DeviceGroupEntity::column_name<"remark">(), service::device::entities::DeviceGroupEntity::column_name<"created_by">() };
            auto insertBuilder = transaction.template repository<service::device::entities::DeviceGroupEntity>().insert_builder();
            ruvia::db_values_builder insertValues(insertColumns);
            insertValues.row({ sql::uuid(id), ruvia::db_expr::value(name), sql::nullableUuid(parentId), ruvia::db_expr::value(status), ruvia::db_expr::value(sortOrder), ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(remark)), ruvia::db_expr::value("")), sql::uuid(c.userId) });
            insertBuilder.insert_from(insertColumns, insertValues.query());
            (void)co_await insertBuilder.execute();
            co_await service::auth::ResourceAcl::grantCreatorManage(
                transaction,
                c.template worker_state<service::common::UuidV7State>(),
                c.userId,
                "device_group",
                id
            );
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> updateGroup(Context& c, std::string_view id, const UpdateDeviceGroupBody& body) {
        auto currentQueryBuilder = db(c).template repository<service::device::entities::DeviceGroupEntity>().query_builder();
        currentQueryBuilder.select({ { "created_by", service::device::entities::DeviceGroupEntity::column<"created_by">().to_expr().cast(ruvia::db_data_type::text) } }).where((ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
        const auto rows = co_await currentQueryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18007, "设备分组不存在", 404);
        }
        co_await requireGroupOwner(c, rows.front()[0].template as<std::string_view>().value_or(std::string_view{}));
        co_await validateParent(c, body, std::string(id));

        auto updateBuilder = db(c).template repository<service::device::entities::DeviceGroupEntity>().update_builder();

        bool changed = false;
        const auto assign = [&](std::string_view column, const ruvia::db_expr& value) {
            updateBuilder.set(ruvia::db_assignment{ column, value });
            changed = true;
        };
        if (body.template get<"name">()) {
            assign("name", ruvia::db_expr::value(body.template get<"name">()->view()));
        }
        if (body.template get<"parentId">()) {
            assign("parent_id", sql::nullableUuid(body.template get<"parentId">()->view()));
        }
        if (body.template get<"status">()) {
            assign("status", ruvia::db_expr::value(body.template get<"status">()->view()));
        }
        if (body.template get<"sortOrder">()) {
            assign("sort_order", ruvia::db_expr::value(static_cast<std::int64_t>(*body.template get<"sortOrder">())));
        }
        if (body.template get<"remark">()) {
            assign("remark", ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(body.template get<"remark">()->view())), ruvia::db_expr::value("")));
        }
        if (!changed) {
            co_return;
        }
        updateBuilder.set(service::device::entities::DeviceGroupEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id));
        (void)co_await updateBuilder.execute();
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> removeGroup(Context& c, std::string_view id) {
        auto currentQueryBuilder = db(c).template repository<service::device::entities::DeviceGroupEntity>().query_builder();
        currentQueryBuilder.select({ { "created_by", service::device::entities::DeviceGroupEntity::column<"created_by">().to_expr().cast(ruvia::db_data_type::text) } }).where((ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
        const auto rows = co_await currentQueryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18007, "设备分组不存在", 404);
        }
        co_await requireGroupOwner(c, rows.front()[0].template as<std::string_view>().value_or(std::string_view{}));
        ruvia::db_query childGroups;
        childGroups.select(sql::integer(1))
            .from(service::device::entities::DeviceGroupEntity::table_name())
            .where((ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"parent_id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
        ruvia::db_query childDevices;
        childDevices.select(sql::integer(1))
            .from(service::device::entities::DeviceEntity::table_name())
            .where((ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">()) == sql::uuid(id)) && ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null());
        auto usedBuilder = db(c).template repository<entities::DeviceGroupEntity>().query_builder();
        usedBuilder.from_nothing().select({ { "used", ruvia::db_expr::binary(ruvia::db_predicate::exists(childGroups), ruvia::db_binary_operator::or_, ruvia::db_predicate::exists(childDevices)) } });
        const auto usedRows = co_await usedBuilder.get_raw_many();
        if (usedRows.front()[0].template as<bool>().value_or(false)) {
            service::common::fail(18009, "请先移除子分组和设备", 409);
        }
        auto removeQueryBuilder = db(c).template repository<service::device::entities::DeviceGroupEntity>().update_builder();
        removeQueryBuilder.set(service::device::entities::DeviceGroupEntity::column<"deleted_at">().set_now()).set(service::device::entities::DeviceGroupEntity::column<"updated_at">().set_now()).where(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(id));
        (void)co_await removeQueryBuilder.execute();
        co_await service::system::OutboxService::notifyCommitted(c);
    }

  private:
    // Native MQTT points not bound to any report, with legacy-command eligibility.
    using MqttUnreportedPoints = std::map<std::string, std::pair<bool, bool>, std::less<>>;

    template <typename Context>
    ruvia::task<DeviceItemDto> loadDetail(Context& c, std::string_view id, MqttUnreportedPoints* unreported = nullptr) {
        const auto actor = co_await DeviceAccessService::instance().actor(c, c.userId);
        auto queryBuilder = db(c).template repository<service::device::entities::DeviceEntity>().query_builder("d");
        DeviceAccessService::addScopedDevicesCtes(queryBuilder, actor);
        selectItemColumns(queryBuilder);

        queryBuilder.from_cte("scoped_device").template join<service::link::entities::LinkEntity>(ruvia::db_join_type::left, "l", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"id">()) == ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"link_id">())).template join<service::edge_node::entities::EdgeNodeEntity>(ruvia::db_join_type::left, "en", ruvia::db_expr::table_column("en", service::edge_node::entities::EdgeNodeEntity::column_name<"id">()) == ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">())).template join<service::device::entities::DeviceModelEntity>(ruvia::db_join_type::inner, "p", ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"device_id">()) == ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">())).where((ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(id)) && (ruvia::db_expr::table_column("d", kAccessRankColumn) > sql::integer(0))).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (rows.empty()) {
            service::common::fail(18001, "设备不存在", 404);
        }
        DeviceItemDto item{};
        fillItem(item, rows.front(), actor, unreported);
        DeviceItems itemById{ { std::string(id), &item } };
        if (auto io = co_await loadExternalIo(db(c), id)) {
            item.template set<"externalIo">(std::move(*io));
        }
        co_await fillLatest(c, itemById);
        co_await deviceCommandPort(c).fillOperations(c, itemById, id);
        co_return item;
    }

    static std::int64_t toInt(std::string_view value, std::int64_t fallback = 0);

    static std::optional<double> parseDouble(std::string_view value);

    static double toDouble(std::string_view value, double fallback = 0);

  public:
    struct HistoryPage {
        std::int64_t page;
        std::int64_t pageSize;
    };

    [[nodiscard]] static ruvia::db_expr columnarPointJson(std::string_view alias = "point") {
        using Data = service::device::entities::DeviceDataEntity;
        const auto col = [alias]<ruvia::fixed_string Name>() {
            return ruvia::db_expr::table_column(alias, Data::column_name<Name>());
        };
        const auto valueType = col.template operator()<"value_type">();
        const auto boolValue = ruvia::db_expr::case_when(
            { { ruvia::db_expr::binary(col.template operator()<"value_bool">(), ruvia::db_binary_operator::equal, sql::boolean(true)), ruvia::db_expr::call("to_jsonb", { sql::integer(1) }) },
              { ruvia::db_expr::binary(col.template operator()<"value_bool">(), ruvia::db_binary_operator::equal, sql::boolean(false)), ruvia::db_expr::call("to_jsonb", { sql::integer(0) }) } },
            (ruvia::db_expr::value("null")).cast(ruvia::db_data_type::jsonb)
        );
        const auto numberValue = ruvia::db_expr::case_when(
            { { col.template operator()<"value_int">().is_not_null(), ruvia::db_expr::call("to_jsonb", { col.template operator()<"value_int">() }) },
              { col.template operator()<"value_text">().is_not_null(), (col.template operator()<"value_text">()).cast(ruvia::db_data_type::jsonb) } },
            ruvia::db_expr::call("to_jsonb", { col.template operator()<"value_double">() })
        );
        const auto jsonValue = ruvia::db_expr::coalesce(
            { (col.template operator()<"value_text">()).cast(ruvia::db_data_type::jsonb),
              (ruvia::db_expr::value("null")).cast(ruvia::db_data_type::jsonb) }
        );
        return ruvia::db_expr::case_when(
            { { ruvia::db_expr::binary(valueType, ruvia::db_binary_operator::equal, sql::text("boolean")), boolValue },
              { ruvia::db_expr::binary(valueType, ruvia::db_binary_operator::equal, sql::text("number")), numberValue },
              { ruvia::db_expr::binary(valueType, ruvia::db_binary_operator::equal, sql::text("null")), (ruvia::db_expr::value("null")).cast(ruvia::db_data_type::jsonb) },
              { ruvia::db_expr::binary(valueType, ruvia::db_binary_operator::equal, sql::text("json")), jsonValue } },
            ruvia::db_expr::call("to_jsonb", { col.template operator()<"value_text">() })
        );
    }

    // 分页：按上报时间倒序取一页，total 为范围内全部记录数。
    // 不分页：按上报时间升序取范围内全部记录；total 至多数到 kHistoryRangeRecordLimit + 1，
    // 超过上限时不聚合任何记录，由调用方按 total 拒绝。计数与记录在同一语句快照内取得。
    template <typename Database>
    static auto historyQuery(Database&& database, std::string_view deviceId, std::string_view start, std::string_view end, std::optional<HistoryPage> page) {
        using Acquisition = service::device::entities::DeviceDataAcquisitionEntity;
        using Data = service::device::entities::DeviceDataEntity;
        const auto inRange = [&] {
            const auto reportTime = ruvia::db_expr::table_column("record", Acquisition::column_name<"report_time">());
            const auto timestamp = [&](std::string_view value) {
                return ruvia::db_expr::value(value).cast(ruvia::db_data_type::timestamp_tz);
            };
            return (ruvia::db_expr::table_column("record", Acquisition::column_name<"device_id">()) == sql::uuid(deviceId)) && (reportTime >= timestamp(start)) && (reportTime <= timestamp(end));
        };
        const auto direction = page ? ruvia::order_direction::desc : ruvia::order_direction::asc;

        ruvia::db_query counted;
        if (page) {
            counted.select(ruvia::db_expr::count()).from(Acquisition::table_name(), "record").where(inRange());
        } else {
            ruvia::db_query bounded;
            bounded.select(sql::integer(1)).from(Acquisition::table_name(), "record").where(inRange()).limit(static_cast<std::uint64_t>(kHistoryRangeRecordLimit + 1));
            counted.select(ruvia::db_expr::count()).from(bounded, "bounded");
        }

        ruvia::db_query filtered;
        filtered
            .select({ ruvia::db_expr::table_column("record", Acquisition::column_name<"id">()), ruvia::db_expr::table_column("record", Acquisition::column_name<"device_id">()), ruvia::db_expr::table_column("record", Acquisition::column_name<"protocol">()), ruvia::db_expr::table_column("record", Acquisition::column_name<"report_time">()), ruvia::db_expr::table_column("record", Acquisition::column_name<"source">()), ruvia::db_expr::table_column("record", Acquisition::column_name<"function_code">()), ruvia::db_expr::table_column("record", Acquisition::column_name<"raw_payload_hex">()) })
            .from(Acquisition::table_name(), "record")
            .where(inRange())
            .order_by(ruvia::db_expr::table_column("record", Acquisition::column_name<"report_time">()), direction)
            .add_order_by(ruvia::db_expr::table_column("record", Acquisition::column_name<"id">()), direction);
        if (page) {
            filtered.limit(static_cast<std::uint64_t>(page->pageSize)).offset(static_cast<std::uint64_t>((page->page - 1) * page->pageSize));
        } else {
            filtered.and_where(ruvia::db_expr::subquery(counted) <= sql::integer(kHistoryRangeRecordLimit));
        }

        const auto pointIdCol = ruvia::db_expr::table_column("point", Data::column_name<"point_id">());
        const auto pointEntry = ruvia::pg_expr::jsonb_build_object({ sql::text("name"), ruvia::db_expr::table_column("point", Data::column_name<"point_name">()), sql::text("value"), columnarPointJson("point"), sql::text("unit"), ruvia::db_expr::table_column("point", Data::column_name<"unit">()), sql::text("value_type"), ruvia::db_expr::table_column("point", Data::column_name<"value_type">()), sql::text("quality"), ruvia::db_expr::table_column("point", Data::column_name<"quality">()) });
        const auto normalizedValues = ruvia::db_expr::coalesce(
            { ruvia::pg_expr::filter(ruvia::db_expr::aggregate("jsonb_object_agg", { pointIdCol, pointEntry }), pointIdCol.is_not_null()),
              ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }
        );
        const auto pointJoinCond = (ruvia::db_expr::table_column("point", Data::column_name<"device_id">()) == ruvia::db_expr::table_column("filtered", Acquisition::column_name<"device_id">())) &&
            (ruvia::db_expr::table_column("point", Data::column_name<"report_time">()) == ruvia::db_expr::table_column("filtered", Acquisition::column_name<"report_time">())) &&
            (ruvia::db_expr::table_column("point", Data::column_name<"acquisition_id">()) == ruvia::db_expr::table_column("filtered", Acquisition::column_name<"id">()));

        ruvia::db_query normalized;
        normalized
            .select({ ruvia::db_expr::table_column("filtered", Acquisition::column_name<"id">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"protocol">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"report_time">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"source">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"function_code">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"raw_payload_hex">()), normalizedValues.as(kNormalizedValuesColumn) })
            .from("filtered")
            .join(ruvia::db_join_type::left, Data::table_name(), "point", pointJoinCond)
            .group_by({ ruvia::db_expr::table_column("filtered", Acquisition::column_name<"id">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"protocol">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"report_time">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"source">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"function_code">()), ruvia::db_expr::table_column("filtered", Acquisition::column_name<"raw_payload_hex">()) });

        auto queryBuilder = database.template repository<Acquisition>().query_builder("normalized");
        queryBuilder.with("counted", counted).with("filtered", filtered).with("normalized", normalized);
        const auto total = ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(counted), sql::integer(0) });
        const auto item = ruvia::pg_expr::jsonb_build_object({ sql::text("id"), ruvia::db_expr::table_column("normalized", Acquisition::column_name<"id">()), sql::text("protocol"), ruvia::db_expr::table_column("normalized", Acquisition::column_name<"protocol">()), sql::text("reportTime"), ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("normalized", Acquisition::column_name<"report_time">()) }), sql::text("source"), ruvia::db_expr::table_column("normalized", Acquisition::column_name<"source">()), sql::text("functionCode"), ruvia::db_expr::table_column("normalized", Acquisition::column_name<"function_code">()), sql::text("values"), ruvia::db_expr::table_column("normalized", kNormalizedValuesColumn), sql::text("rawPayloadHex"), ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("normalized", Acquisition::column_name<"raw_payload_hex">()), ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb) }) });
        const std::array<ruvia::db_order_term, 2> historyOrder{ { ruvia::db_order_term{ ruvia::db_expr::table_column("normalized", Acquisition::column_name<"report_time">()), direction, ruvia::db_nulls_order::default_ },
                                                                  ruvia::db_order_term{ ruvia::db_expr::table_column("normalized", Acquisition::column_name<"id">()), direction, ruvia::db_nulls_order::default_ } } };
        const auto list = ruvia::db_expr::coalesce({ ruvia::pg_expr::jsonb_agg(item, historyOrder), ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb) });
        // 不分页时整个范围即唯一一页：page 为 1，pageSize 等于返回条数，totalPages 为 0（无记录）或 1。
        const auto bigint = [&](std::int64_t value) {
            return ruvia::db_expr::value(value).cast(ruvia::db_data_type::big_int);
        };
        const auto pageNumber = page ? bigint(page->page) : bigint(1);
        const auto pageSize = page ? bigint(page->pageSize) : total;
        const auto totalPages = page ? ruvia::db_expr::call("ceil", { ruvia::db_expr::binary(ruvia::db_expr(total).cast(ruvia::db_data_type::numeric), ruvia::db_binary_operator::divide, ruvia::db_expr(pageSize).cast(ruvia::db_data_type::numeric)) }).cast(ruvia::db_data_type::big_int)
                                     : ruvia::db_expr::least({ total, bigint(1) });
        queryBuilder.select({ { "value0", ruvia::pg_expr::jsonb_build_object({ sql::text("list"), list, sql::text("total"), total, sql::text("page"), pageNumber, sql::text("pageSize"), pageSize, sql::text("totalPages"), totalPages }).cast(ruvia::db_data_type::text) }, { "value1", total } }).from_cte("normalized");
        return queryBuilder;
    }

  private:
    // 列顺序必须与 fillItem 的 row 下标严格对应。
    static ruvia::db_expr sortOrderExpression(const ruvia::db_expr& protocolParams);

    static void selectItemColumns(auto& target) {
        const auto protocolParams = ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"protocol_params">());
        const auto endpoint = ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"endpoint">());
        const auto protocolConfig = ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"config">());
        const auto emptyArray = ruvia::db_expr::value("[]").cast(ruvia::db_data_type::jsonb);
        const auto nullableJsonText = [&](std::string_view key) {
            return ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolParams, key), ruvia::db_expr::value(""));
        };
        const auto numericText = ruvia::pg_expr::json_get_text(protocolParams, "online_timeout");
        const auto numericOnlineTimeout = ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ numericText, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), ruvia::db_expr(numericText).cast(ruvia::db_data_type::integer) } });
        const auto onlineTimeout = ruvia::db_expr::coalesce({ numericOnlineTimeout, sql::integer(300) });
        const auto timezone = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolParams, "timezone"), ruvia::db_expr::value("")), ruvia::db_expr::value(service::message::device::kDefaultTimezone) });
        const auto edgeExecution = ruvia::db_expr::binary(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"execution">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("edge"));

        ruvia::pg_query functionCount;
        const auto functions = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"config">()), "funcs"), emptyArray });
        const auto function = ruvia::db_expr::table_column("function", kJsonEachValueColumn);
        const auto elements = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(function, "elements"), emptyArray });
        const auto responseElements = ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(function, "responseElements"), emptyArray });
        const auto elementCount = ruvia::db_expr::call("jsonb_array_length", { elements });
        const auto responseElementCount = ruvia::db_expr::call("jsonb_array_length", { responseElements });
        const std::array<ruvia::pg_source_column, 1> sourceColumns7{ { { .name_ = "value" } } };
        functionCount
            .select(ruvia::db_expr::coalesce({ ruvia::db_expr::aggregate("sum", { ruvia::db_expr::binary(elementCount, ruvia::db_binary_operator::add, responseElementCount) }), sql::integer(0) }))
            .from_function(ruvia::db_expr::call("jsonb_array_elements", { functions }), "function", { .columns_ = sourceColumns7 });
        const auto protocolElementCount = ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"protocol">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("Modbus")), ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolConfig, "registers"), emptyArray }) }) }, { ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"protocol">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("S7")), ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolConfig, "areas"), emptyArray }) }) } }, ruvia::db_expr::case_when({ { ruvia::db_expr::binary(ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"protocol">()), ruvia::db_binary_operator::equal, ruvia::db_expr::value("SL651")), ruvia::db_expr::coalesce({ ruvia::db_expr::subquery(functionCount.query()), sql::integer(0) }) } }, ruvia::db_expr::call("jsonb_array_length", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolConfig, "points"), emptyArray }) })));

        target.select({ { "id", sql::text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"id">())) }, { "name", ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"name">()) }, { "value2", ruvia::pg_expr::json_get_text(protocolParams, "device_code") }, { "link_id", sql::text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"link_id">())) }, { "value4", nullableJsonText("target_id") }, { "protocol_config_id", sql::text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"protocol_config_id">())) }, { "group_id", sql::text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"group_id">())) }, { "status", ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"status">()) }, { "value8", onlineTimeout }, { "value9", DeviceAccessService::remoteControlEnabled(protocolParams) }, { "value10", nullableJsonText("modbus_mode") }, { "value11", nullableJsonText("slave_id") }, { "value12", timezone }, { "value13", ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(protocolParams, "heartbeat"), "mode") }, { "value14", ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(protocolParams, "heartbeat"), "content") }, { "value15", ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(protocolParams, "registration"), "mode") }, { "value16", ruvia::pg_expr::json_get_text(ruvia::pg_expr::json_get(protocolParams, "registration"), "content") }, { "remark", ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"remark">()), ruvia::db_expr::value("") }) }, { "created_by", sql::text(ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"created_by">())) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"created_at">()) }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"updated_at">()) }) }, { "value21", ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"name">()), ruvia::db_expr::value("") }) }, { "value22", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(endpoint, "mode"), ruvia::db_expr::value("") }) }, { "protocol", ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"protocol">()), ruvia::db_expr::value("") }) }, { "value24", ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"name">()) }, { "value25", ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"protocol">()) }, { "value26", ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolConfig, "readInterval"), ruvia::db_expr::value("")) }, { "value27", ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(protocolConfig, "storagePolicy"), ruvia::db_expr::value("")) }, { "value28", protocolElementCount }, { "value29", ruvia::db_expr::table_column("d", kAccessRankColumn) }, { "edge_node_id", ruvia::db_expr::case_when({ { edgeExecution, sql::text(ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"edge_node_id">())) } }) }, { "value31", ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("en", service::edge_node::entities::EdgeNodeEntity::column_name<"name">()), ruvia::db_expr::value("") }) }, { "imei", ruvia::db_expr::coalesce({ ruvia::db_expr::table_column("en", service::edge_node::entities::EdgeNodeEntity::column_name<"imei">()), ruvia::db_expr::value("") }) }, { "value33", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "transport"), ruvia::db_expr::value("")) } }) }, { "value34", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "interface"), ruvia::db_expr::value("")) } }) }, { "value35", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "mode"), ruvia::db_expr::value("")) } }) }, { "value36", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "ip"), ruvia::db_expr::value("")) } }) }, { "value37", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "port"), ruvia::db_expr::value("")) } }) }, { "value38", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "baud_rate"), ruvia::db_expr::value("")) } }) }, { "value39", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "data_bits"), ruvia::db_expr::value("")) } }) }, { "value40", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "stop_bits"), ruvia::db_expr::value("")) } }) }, { "value41", ruvia::db_expr::case_when({ { edgeExecution, ruvia::db_expr::null_if(ruvia::pg_expr::json_get_text(endpoint, "parity"), ruvia::db_expr::value("")) } }) }, { "debug_enabled", ruvia::db_expr::table_column("d", service::device::entities::DeviceEntity::column_name<"debug_enabled">()) }, { "value43", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"debug_enabled">()) }, { "value44", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get(protocolParams, "parameters"), ruvia::db_expr::value("{}").cast(ruvia::db_data_type::jsonb) }) }, { "config", ruvia::db_expr::table_column("p", service::device::entities::DeviceModelEntity::column_name<"config">()) }, { "sort_order", sortOrderExpression(protocolParams) } });
    }

    static std::vector<std::string> mqttCardPointIds(std::string_view wire, MqttUnreportedPoints* unreported, bool canCommand);

    template <typename Row>
    static void fillItem(DeviceItemDto& item, Row&& row, const DeviceActor& actor, MqttUnreportedPoints* unreported = nullptr) {
        item.template set<"parameters">(std::move(ruvia::json_object::parse(row[44].template as<std::string>().value_or("{}"))).value());
        auto parameterConfig = std::move(ruvia::parse_json<service::common::DeviceParameterConfiguration>(row[45].template as<std::string_view>().value_or("{}"))).value();
        if (parameterConfig.template get<"identityProperty">()) {
            item.template set<"identityProperty">(*parameterConfig.template get<"identityProperty">());
        }
        if (parameterConfig.template get<"parameters">()) {
            item.template set<"parameterDefinitions">(*std::move(parameterConfig).template take<"parameters">());
        }
        item.template set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"name">(row[1].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"debugEnabled">(row[42].template as<bool>().value_or(false));
        item.template set<"linkDebugEnabled">(row[43].template as<bool>().value_or(false));
        item.template set<"deviceCode">(row[2].template as<std::string_view>().value_or(std::string_view{}));
        if (!row[3].is_null()) {
            item.template set<"linkId">(row[3].template as<std::string_view>().value_or(std::string_view{}));
        }
        if (!row[4].is_null()) {
            item.template set<"targetId">(row[4].template as<std::string_view>().value_or(std::string_view{}));
        }
        item.template set<"protocolConfigId">(row[5].template as<std::string_view>().value_or(std::string_view{}));
        if (!row[6].is_null()) {
            item.template set<"groupId">(row[6].template as<std::string_view>().value_or(std::string_view{}));
        }
        item.template set<"sortOrder">(row[46].template as<std::int64_t>().value_or(0));
        item.template set<"status">(row[7].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"onlineTimeout">(row[8].template as<std::int64_t>().value_or(0));
        item.template set<"remoteControl">(row[9].template as<bool>().value_or(false));
        if (!row[10].is_null()) {
            item.template set<"modbusMode">(row[10].template as<std::string_view>().value_or(std::string_view{}));
        }
        if (const auto value = row[11].template as<std::int64_t>()) {
            item.template set<"slaveId">(*value);
        }
        item.template set<"timezone">(row[12].template as<std::string_view>().value_or(std::string_view{}));
        {
            DevicePacketDto heartbeat{};
            if (!row[13].is_null()) {
                heartbeat.template set<"mode">(row[13].template as<std::string_view>().value_or(std::string_view{}));
            }
            if (!row[14].is_null()) {
                heartbeat.template set<"content">(row[14].template as<std::string_view>().value_or(std::string_view{}));
            }
            item.template set<"heartbeat">(std::move(heartbeat));
        }
        if (row[30].is_null()) {
            DevicePacketDto registration{};
            if (!row[15].is_null()) {
                registration.template set<"mode">(row[15].template as<std::string_view>().value_or(std::string_view{}));
            }
            if (!row[16].is_null()) {
                registration.template set<"content">(row[16].template as<std::string_view>().value_or(std::string_view{}));
            }
            item.template set<"registration">(std::move(registration));
        }
        item.template set<"remark">(row[17].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"createdBy">(row[18].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"createdAt">(row[19].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"updatedAt">(row[20].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"linkName">(row[21].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"linkMode">(row[22].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"linkProtocol">(row[23].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"protocolName">(row[24].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"protocolType">(row[25].template as<std::string_view>().value_or(std::string_view{}));
        if (!row[26].is_null()) {
            if (const auto value = parseDouble(row[26].template as<std::string_view>().value_or(std::string_view{}))) {
                item.template set<"readInterval">(*value);
            }
        }
        if (!row[27].is_null()) {
            item.template set<"storagePolicy">(row[27].template as<std::string_view>().value_or(std::string_view{}));
        }
        const auto capabilities = DeviceAccessService::capabilities(
            actor,
            DeviceAccessService::rank(row[29].template as<std::int64_t>().value_or(0)),
            row[9].template as<bool>().value_or(false)
        );
        item.template set<"elementCount">(row[28].template as<std::int64_t>().value_or(0));
        if (row[25].template as<std::string_view>().value_or("") == "MQTT") {
            const auto points = mqttCardPointIds(row[45].template as<std::string_view>().value_or("{}"), unreported, capabilities.canCommand);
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
        if (!row[30].is_null()) {
            item.template set<"edgeNodeId">(row[30].template as<std::string_view>().value_or(std::string_view{}));
            item.template set<"edgeNodeName">(row[31].template as<std::string_view>().value_or(std::string_view{}));
            item.template set<"edgeNodeImei">(row[32].template as<std::string_view>().value_or(std::string_view{}));
        }
        if (!row[33].is_null()) {
            item.template set<"edgeTransport">(row[33].template as<std::string_view>().value_or(std::string_view{}));
        }
        if (!row[34].is_null()) {
            item.template set<"edgeInterface">(row[34].template as<std::string_view>().value_or(std::string_view{}));
        }
        if (!row[35].is_null()) {
            item.template set<"edgeMode">(row[35].template as<std::string_view>().value_or(std::string_view{}));
        }
        if (!row[36].is_null()) {
            item.template set<"edgeIp">(row[36].template as<std::string_view>().value_or(std::string_view{}));
        }
        if (const auto value = row[37].template as<std::int64_t>()) {
            item.template set<"edgePort">(*value);
        }
        if (const auto value = row[38].template as<std::int64_t>()) {
            item.template set<"serialBaudRate">(*value);
        }
        if (const auto value = row[39].template as<std::int64_t>()) {
            item.template set<"serialDataBits">(*value);
        }
        if (const auto value = row[40].template as<std::int64_t>()) {
            item.template set<"serialStopBits">(*value);
        }
        if (!row[41].is_null()) {
            item.template set<"serialParity">(row[41].template as<std::string_view>().value_or(std::string_view{}));
        }
    }

    template <typename Context, typename Item>
    static ruvia::task<void>
    fillLatest(Context& c, const std::map<std::string, Item*, std::less<>>& items) {
        if (items.empty()) {
            co_return;
        }
        auto pipeline = redis(c).pipeline();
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
                applyLatestElements(*binding.item, replies[index]);
            } else if (binding.kind == ReplyKind::edgeSession) {
                if (index + 1 < bindings.size() && index + 1 < replies.size() &&
                    bindings[index + 1].kind == ReplyKind::edgeDevice &&
                    bindings[index + 1].item == binding.item) {
                    applyEdgeRuntime(*binding.item, replies[index], replies[index + 1]);
                    ++index;
                }
            }
        }
    }

    static std::string redisArrayField(const ruvia::redis_value& value, std::size_t index);

    static std::optional<std::string> jsonString(const ruvia::json_value& object, std::string_view field);

    static std::int64_t jsonInt(const ruvia::json_value& object, std::string_view field, std::int64_t fallback);

    static double jsonDouble(const ruvia::json_value& object, std::string_view field, double fallback);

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

    template <typename Item>
    static void applyEdgeRuntime(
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

    template <typename Item>
    static void applyLatestElements(Item& item, const ruvia::redis_value& reply) {
        if (reply.kind() != ruvia::redis_value::kind_type::array) {
            return;
        }
        bool hasElementIds = false;
        std::set<std::string, std::less<>> elementIds;
        std::map<std::string, LatestElement, std::less<>> latest;

        const auto& entries = reply.array();
        for (std::size_t index = 0; index + 1 < entries.size(); index += 2) {
            if (!entries[index].is_string() ||
                !entries[index + 1].is_string()) {
                continue;
            }
            const auto field = entries[index].string();
            if (field == "_element_ids") {
                hasElementIds = true;
                const auto parsed = std::move(ruvia::json_value::parse(entries[index + 1].string())).value();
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
            const auto parsed = std::move(ruvia::json_value::parse(entries[index + 1].string())).value();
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
            if (const auto visible = parsed.template get<bool>("visible").take_value()) {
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
            if (!element.dataType.empty()) {
                dto.template set<"dataType">(element.dataType);
            }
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
    static std::string packetJson(const std::optional<DevicePacketBody>& packet);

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
            if (!ruvia::uuid::try_parse(id)) {
                service::common::fail(18002, "边缘节点 ID 无效", 400);
            }
            auto queryBuilder = transaction.template repository<service::edge_node::entities::EdgeNodeEntity>().query_builder();
            queryBuilder.select({ { "id", ruvia::db_expr::column(service::edge_node::entities::EdgeNodeEntity::column_name<"id">()) } }).where(service::edge_node::entities::EdgeNodeEntity::column<"id">() == id).lock({ .mode_ = ruvia::db_row_lock::update });
            (void)co_await queryBuilder.get_raw_many();
        }
    }

    template <typename Database>
    static ruvia::task<std::optional<DeviceExternalIoBody>> loadExternalIo(Database&& database, std::string_view id) {
        using Source = entities::ExternalIoSourceEntity;
        auto builder = database.template repository<Source>().query_builder();
        builder.select({ { "model", sql::text(Source::column<"protocol_config_id">().to_expr()) }, { "derived", Source::column<"derived_config">().to_expr() } })
            .where(Source::column<"device_id">() == id);
        const auto rows = co_await builder.get_raw_many();
        if (rows.empty()) {
            co_return std::nullopt;
        }
        DeviceExternalIoBody result{};
        result.template set<"protocolConfigId">(rows.front()[0].template as<std::string_view>().value_or(""));
        auto derived = std::move(ruvia::parse_json<service::protocol::DerivedPointsConfig>(rows.front()[1].template as<std::string_view>().value_or("{}"))).value();
        if (derived.template get<"derivedPoints">()) {
            result.template set<"derivedPoints">(*std::move(derived).template take<"derivedPoints">());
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
        auto builder = transaction.template repository<Source>().delete_builder();
        builder.where(Source::column<"device_id">() == id);
        (void)co_await builder.execute();
    }

    // 写入后、提交前复核：设备所在边缘节点固件能计算其全部派生点（设备型号、外部 IO 方案、设备级）。
    static ruvia::task<void> requireEdgeDerivedFunctions(ruvia::db_transaction& transaction, std::string_view id);

    template <typename Context>
    static ruvia::task<void> saveExternalIo(Context& c, ruvia::db_transaction& transaction, std::string_view id, std::string_view linkId, std::string_view primaryModelId, const DeviceExternalIoBody& input) {
        using Link = service::link::entities::LinkEntity;
        using Node = service::edge_node::entities::EdgeNodeEntity;
        using Model = service::protocol::entities::ProtocolConfigEntity;
        using Source = entities::ExternalIoSourceEntity;
        auto builder = transaction.template repository<Link>().query_builder("l");
        builder.select({ { "node", sql::text(Link::column<"edge_node_id">().with_alias("l").to_expr()) }, { "capability", Node::column<"capability">().with_alias("n").to_expr() }, { "model", Node::column<"model">().with_alias("n").to_expr() } })
            .template join<Node>(ruvia::db_join_type::inner, "n", Node::column<"id">().with_alias("n").to_expr() == Link::column<"edge_node_id">().with_alias("l").to_expr())
            .where((Link::column<"id">().with_alias("l").to_expr() == sql::uuid(linkId)) && (Link::column<"execution">().with_alias("l").to_expr() == ruvia::db_expr::value("edge")) && (Node::column<"enrollment_status">().with_alias("n").to_expr() == ruvia::db_expr::value("approved")))
            .lock({ .mode_ = ruvia::db_row_lock::update });
        const auto nodes = co_await builder.get_raw_many();
        if (nodes.empty()) {
            service::common::fail(18002, "外部 IO 必须与设备采集链路属于同一边缘节点", 400);
        }
        const std::string nodeId(nodes.front()[0].template as<std::string_view>().value_or(""));
        const auto capability = std::move(ruvia::json_value::parse(nodes.front()[1].template as<std::string_view>().value_or("{}"))).value();
        const auto ioCapability = capability.template get<ruvia::json_value>("externalIo").take_value();
        if (!ioCapability || !static_cast<bool>(ioCapability->template get<bool>("supported").take_value().value_or(false))) {
            service::common::fail(18002, "该边缘节点固件未声明外部 IO 能力，请先升级固件", 400);
        }
        auto modelsBuilder = transaction.template repository<Model>().query_builder();
        const std::string ioModelId(input.template get<"protocolConfigId">().view());
        modelsBuilder.select({ { "id", sql::text(Model::column<"id">().to_expr()) }, { "protocol", Model::column<"protocol">().to_expr() }, { "config", Model::column<"config">().to_expr() } })
            .where(((Model::column<"id">() == primaryModelId) || (Model::column<"id">() == std::string_view(ioModelId))) && Model::column<"deleted_at">().to_expr().is_null() && (Model::column<"enabled">() == true))
            .lock({ .mode_ = ruvia::db_row_lock::update });
        const auto models = co_await modelsBuilder.get_raw_many();
        std::string primaryConfig = primaryModelId == ioModelId ? "{}" : "", ioConfig;
        for (const auto& row : models) {
            if (row[0].template as<std::string_view>().value_or("") == ioModelId && row[1].template as<std::string_view>().value_or("") == "ExternalIO") {
                ioConfig = row[2].template as<std::string_view>().value_or("{}");
            } else if (row[0].template as<std::string_view>().value_or("") == primaryModelId) {
                primaryConfig = row[2].template as<std::string_view>().value_or("{}");
            }
        }
        if (primaryConfig.empty() || ioConfig.empty()) {
            service::common::fail(18002, "采集协议或外部 IO 配置不存在或未启用", 400);
        }
        if (primaryModelId == ioModelId) {
            const auto protocols = capability.template get<ruvia::array<ruvia::string>>("protocols").take_value();
            if (!protocols || std::ranges::none_of(*protocols, [](const auto& protocol) {
                    return protocol.view() == "ExternalIO";
                })) {
                service::common::fail(18002, "节点固件不支持独立外部 IO，请先升级固件", 400);
            }
        }
        const auto io = std::move(ruvia::parse_json<service::protocol::ExternalIoConfig>(ioConfig)).value();
        service::protocol::ProtocolService::validateExternalIoCapability(io, nodes.front()[2].template as<std::string_view>().value_or(""), capability);
        co_await service::protocol::ProtocolService::requireExternalIoOutputs(transaction, nodeId, id, ioModelId, io);
        service::protocol::DerivedPointsConfig derived{};
        if (input.template get<"derivedPoints">()) {
            derived.template set<"derivedPoints">(*input.template get<"derivedPoints">());
        }
        const auto derivedValue = ruvia::json_value(derived);
        const std::array sources{ std::move(ruvia::json_value::parse(primaryConfig)).value(), std::move(ruvia::json_value::parse(ioConfig)).value() };
        (void)service::protocol::ProtocolService::validateDerivedPoints(derivedValue, sources);
        Source source;
        source.template set<"device_id">(id).template set<"link_id">(linkId).template set<"node_id">(nodeId).template set<"protocol_config_id">(ioModelId).template set<"derived_config">(derivedValue.view());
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
            std::set<std::string, std::less<>> names;
            const bool valid = parameters->for_each_field([&](std::string_view name, const ruvia::json_value&) {
                return service::common::isValidDeviceParameterName(name) && names.emplace(name).second && names.size() <= 256;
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
            auto groupQueryBuilder = transaction.template repository<service::device::entities::DeviceGroupEntity>().query_builder();
            groupQueryBuilder.select({ { "value0", sql::integer(1) } }).where((ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(body.template get<"groupId">()->view())) && ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
            const auto group = co_await groupQueryBuilder.get_raw_many();
            if (group.empty()) {
                service::common::fail(18003, "设备分组不存在", 400);
            }
        }
        if (configId.empty() || linkId.empty()) {
            co_return;
        }

        auto relationQueryBuilder = transaction.template repository<service::link::entities::LinkEntity>().query_builder("l");
        relationQueryBuilder.select({ { "protocol", ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"protocol">()) }, { "config", ruvia::db_expr::table_column("p", service::protocol::entities::ProtocolConfigEntity::column_name<"config">()) } }).template join<service::protocol::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "p", ruvia::db_expr::table_column("p", service::protocol::entities::ProtocolConfigEntity::column_name<"protocol">()) == ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"protocol">())).where((ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"id">()) == sql::uuid(linkId)) && (ruvia::db_expr::table_column("p", service::protocol::entities::ProtocolConfigEntity::column_name<"id">()) == sql::uuid(configId)) && ruvia::db_expr::table_column("l", service::link::entities::LinkEntity::column_name<"deleted_at">()).is_null() && ruvia::db_expr::table_column("p", service::protocol::entities::ProtocolConfigEntity::column_name<"deleted_at">()).is_null());
        const auto relation = co_await relationQueryBuilder.get_raw_many();
        if (relation.empty()) {
            service::common::fail(18003, "通道或设备类型不存在，或协议不一致", 400);
        }
        const std::string configProtocol(relation.front()[0].template as<std::string_view>().value_or(""));
        if (const auto& values = body.template get<"parameters">(); values && configProtocol != "MQTT") {
            const auto definition = std::move(ruvia::parse_json<service::common::DeviceParameterConfiguration>(relation.front()[1].template as<std::string_view>().value_or("{}"))).value();

            if (const auto& fields = definition.template get<"parameters">(); fields) {
                for (const auto& field : *fields) {
                    const auto name = field.template get<"name">().view();
                    const auto value = values->template get<ruvia::json_value>(name).take_value();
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
                const auto values = std::move(ruvia::json_value::parse(body.template get<"parameters">()->view())).value();
                const auto config = std::move(ruvia::json_value::parse(relation.front()[1].template as<std::string_view>().value_or("{}"))).value();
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

    static bool packetEnabled(const std::optional<DevicePacketBody>& packet);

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
        currentDevice.select({ ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">()), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_config_id">()), ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">()) })
            .from(service::device::entities::DeviceEntity::table_name())
            .where((ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(excluded)) && ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null());
        const auto currentParams = ruvia::db_expr::table_column("current", service::device::entities::DeviceEntity::column_name<"protocol_params">());
        const auto candidateLink = ruvia::db_expr::coalesce({ sql::nullableUuid(inLinkId), ruvia::db_expr::table_column("current", service::device::entities::DeviceEntity::column_name<"link_id">()) });
        const auto candidateTarget = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inTargetId)), ruvia::db_expr::value("")), ruvia::pg_expr::json_get_text(currentParams, "target_id"), ruvia::db_expr::value("") });
        const auto candidateConfig = ruvia::db_expr::coalesce({ sql::nullableUuid(inConfigId), ruvia::db_expr::table_column("current", service::device::entities::DeviceEntity::column_name<"protocol_config_id">()) });
        const auto inputSlave = ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inSlaveId)), ruvia::db_expr::value(""));
        const auto storedSlave = ruvia::pg_expr::json_get_text(currentParams, "slave_id");
        const auto parseSlave = [&](const ruvia::db_expr& value) {
            return ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ value, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), ruvia::db_expr(value).cast(ruvia::db_data_type::integer) } });
        };
        const auto candidateSlave = ruvia::db_expr::coalesce({ parseSlave(inputSlave), parseSlave(storedSlave), sql::integer(1) });
        const auto defaultPacket = ruvia::db_expr::value(R"({"mode":"OFF"})").cast(ruvia::db_data_type::jsonb);
        const auto candidateRegistration = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inRegistration)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::jsonb), ruvia::pg_expr::json_get(currentParams, "registration"), defaultPacket });
        const auto candidateHeartbeat = ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(sql::text(ruvia::db_expr::value(inHeartbeat)), ruvia::db_expr::value("")).cast(ruvia::db_data_type::jsonb), ruvia::pg_expr::json_get(currentParams, "heartbeat"), defaultPacket });
        const auto [registrationModeExpr, registrationKeyExpr] = registrationIdentityExpr(candidateRegistration);
        const auto heartbeatModeExpr = ruvia::db_expr::call("upper", { ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(candidateHeartbeat, "mode"), ruvia::db_expr::value("OFF") }) });
        auto candidateBuilder = transaction.template repository<service::link::entities::LinkEntity>().query_builder("link");
        candidateBuilder.with("current_device", currentDevice);
        ruvia::pg_query_builder(candidateBuilder).from_function(ruvia::db_expr::call("generate_series", { sql::integer(1), sql::integer(1) }), "base");
        candidateBuilder
            .select({ { "link_id", sql::text(candidateLink) }, { "mode", ruvia::pg_expr::json_get_text(ruvia::db_expr::table_column("link", service::link::entities::LinkEntity::column_name<"endpoint">()), "mode") }, { "protocol", ruvia::db_expr::table_column("protocol", service::protocol::entities::ProtocolConfigEntity::column_name<"protocol">()) }, { "target", candidateTarget }, { "slave", candidateSlave }, { "registration_mode", registrationModeExpr }, { "registration_key", registrationKeyExpr }, { "heartbeat_mode", heartbeatModeExpr } })
            .join_cte(ruvia::db_join_type::left, "current_device", "current", sql::boolean(true).is_true())
            .template join<service::link::entities::LinkEntity>(ruvia::db_join_type::inner, "link", (ruvia::db_expr::table_column("link", service::link::entities::LinkEntity::column_name<"id">()) == candidateLink) && ruvia::db_expr::table_column("link", service::link::entities::LinkEntity::column_name<"deleted_at">()).is_null())
            .template join<service::protocol::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "protocol", (ruvia::db_expr::table_column("protocol", service::protocol::entities::ProtocolConfigEntity::column_name<"id">()) == candidateConfig) && ruvia::db_expr::table_column("protocol", service::protocol::entities::ProtocolConfigEntity::column_name<"deleted_at">()).is_null())
            .limit(1);
        const auto candidate = co_await candidateBuilder.get_raw_many();
        if (candidate.empty()) {
            co_return;
        }

        const auto& current = candidate.front();
        const std::string linkId(current[0].template as<std::string_view>().value_or(std::string_view{}));
        const std::string linkMode(current[1].template as<std::string_view>().value_or(std::string_view{}));
        const std::string protocol(current[2].template as<std::string_view>().value_or(std::string_view{}));
        const std::string targetId(current[3].template as<std::string_view>().value_or(std::string_view{}));
        const auto slaveId = current[4].template as<std::int64_t>().value_or(0);
        const std::string registrationMode(current[5].template as<std::string_view>().value_or(std::string_view{}));
        const std::string registrationKey(current[6].template as<std::string_view>().value_or(std::string_view{}));
        const std::string heartbeatMode(current[7].template as<std::string_view>().value_or(std::string_view{}));
        if (linkMode != "TCP Server" || protocol == "SL651") {
            if (registrationMode != "OFF" || heartbeatMode != "OFF") {
                service::common::fail(18002, protocol == "SL651" ? "SL651 设备不支持配置注册包或心跳包" : "仅 TCP Server 设备支持配置注册包或心跳包", 400);
            }
        }
        if (protocol != "Modbus" && protocol != "S7" && protocol != "MC" && protocol != "FINS") {
            co_return;
        }

        const auto siblingParams = ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"protocol_params">());
        const auto siblingSlaveText = ruvia::pg_expr::json_get_text(siblingParams, "slave_id");
        const auto siblingSlave = ruvia::db_expr::coalesce({ ruvia::db_expr::case_when({ { ruvia::pg_expr::regex(ruvia::db_expr::coalesce({ siblingSlaveText, ruvia::db_expr::value("") }), "^-?[0-9]{1,18}$"), ruvia::db_expr(siblingSlaveText).cast(ruvia::db_data_type::integer) } }), sql::integer(1) });
        const auto [siblingMode, siblingKey] = registrationIdentityExpr(ruvia::pg_expr::json_get(siblingParams, "registration"));
        auto siblingsQueryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().query_builder("device");
        siblingsQueryBuilder.select({ { "name", ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"name">()) }, { "value1", siblingSlave }, { "value2", ruvia::db_expr::coalesce({ ruvia::pg_expr::json_get_text(siblingParams, "target_id"), ruvia::db_expr::value("") }) }, { "value3", siblingMode }, { "value4", siblingKey } }).template join<service::protocol::entities::ProtocolConfigEntity>(ruvia::db_join_type::inner, "config", (ruvia::db_expr::table_column("config", service::protocol::entities::ProtocolConfigEntity::column_name<"id">()) == ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"protocol_config_id">())) && ruvia::db_expr::table_column("config", service::protocol::entities::ProtocolConfigEntity::column_name<"deleted_at">()).is_null()).where((ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"link_id">()) == sql::uuid(linkId)) && (ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"id">()) != sql::uuid(excluded)) && ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null() && (ruvia::db_expr::table_column("config", service::protocol::entities::ProtocolConfigEntity::column_name<"protocol">()) == ruvia::db_expr::value(protocol))).order_by(ruvia::db_expr::table_column("device", service::device::entities::DeviceEntity::column_name<"id">()));
        const auto siblings = co_await siblingsQueryBuilder.get_raw_many();

        if (linkMode == "TCP Client") {
            if (targetId.empty()) {
                co_return;
            }
            for (const auto& sibling : siblings) {
                if (sibling[2].template as<std::string_view>().value_or(std::string_view{}) != targetId) {
                    continue;
                }
                const std::string name(sibling[0].template as<std::string_view>().value_or(std::string_view{}));
                if (protocol == "S7" || protocol == "MC" || protocol == "FINS") {
                    service::common::fail(
                        18006,
                        protocol + " 同一目标地址只能关联一个设备，冲突设备: " + name,
                        409
                    );
                }
                if (sibling[1].template as<std::int64_t>().value_or(0) == slaveId) {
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
                const std::string name(sibling[0].template as<std::string_view>().value_or(std::string_view{}));
                if (sibling[3].template as<std::string_view>().value_or(std::string_view{}) == "OFF") {
                    service::common::fail(
                        18006,
                        "Modbus TCP Server 链路存在未配置注册包的设备: " + name,
                        409
                    );
                }
                if (sibling[4].template as<std::string_view>().value_or(std::string_view{}) == registrationKey && sibling[1].template as<std::int64_t>().value_or(0) == slaveId) {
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
                if (sibling[4].template as<std::string_view>().value_or(std::string_view{}) == registrationKey) {
                    service::common::fail(18006, protocol + " TCP Server 同一链路下注册码重复，冲突设备: " + sibling[0].template as<std::string>().value_or(std::string{}), 409);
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
        ruvia::db_query currentLink;
        currentLink.select(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">()))
            .from(service::device::entities::DeviceEntity::table_name())
            .where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(excluded))
            .limit(1);
        const auto nameMatch = (sql::text(nameValue) != sql::text("")) && (ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"name">()) == ruvia::db_expr::value(nameValue));
        const auto codeMatch = (sql::text(codeValue) != sql::text("")) && (ruvia::pg_expr::json_get_text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"protocol_params">()), "device_code") == ruvia::db_expr::value(codeValue)) && (ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"link_id">()) == ruvia::db_expr::coalesce({ sql::nullableUuid(linkValue), ruvia::db_expr::subquery(currentLink) }));
        auto queryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().query_builder();
        queryBuilder.select({ { "value0", sql::integer(1) } }).where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null() && (ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) != sql::uuid(excluded)) && (nameMatch || codeMatch)).limit(1);
        const auto rows = co_await queryBuilder.get_raw_many();
        if (!rows.empty()) {
            service::common::fail(18004, "设备名称已存在或同一链路的设备编码重复", 409);
        }
    }

    // ----- 设备分组私有工具 -----

    template <typename Row>
    static void fillGroup(DeviceGroupItemDto& item, const Row& row, const DeviceActor& actor) {
        item.template set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"name">(row[1].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"parentId">(row[2].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"status">(row[3].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"sortOrder">(row[4].template as<std::int64_t>().value_or(0));
        item.template set<"remark">(row[5].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"deviceCount">(row[6].template as<std::int64_t>().value_or(0));
        item.template set<"createdAt">(row[7].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"updatedAt">(row[8].template as<std::string_view>().value_or(std::string_view{}));
        item.template set<"canShare">(
            actor.canGroupShare &&
            (actor.superadmin ||
             row[9].template as<std::string_view>().value_or(std::string_view{}) == actor.userId)
        );
    }

    template <typename Context, typename Body>
    ruvia::task<void> validateParent(Context& c, const Body& body, std::optional<std::string> currentId) {
        using Group = service::device::entities::DeviceGroupEntity;
        const auto& parent = body.template get<"parentId">();
        if (!parent || parent->view().empty()) {
            co_return;
        }
        if (!ruvia::uuid::try_parse(parent->view())) {
            service::common::fail(18008, "上级分组必须是 UUID", 400);
        }
        if (currentId && parent->view() == *currentId) {
            service::common::fail(18009, "上级分组不能是自身", 409);
        }
        if (!currentId) {
            auto queryBuilder = db(c).template repository<Group>().query_builder();
            queryBuilder.select({ { "value0", sql::integer(1) } })
                .where((ruvia::db_expr::column(Group::column_name<"id">()) == sql::uuid(parent->view())) && ruvia::db_expr::column(Group::column_name<"deleted_at">()).is_null())
                .limit(1);
            if ((co_await queryBuilder.get_raw_many()).empty()) {
                service::common::fail(18008, "上级分组不存在", 400);
            }
            co_return;
        }
        ruvia::db_query ancestorBase;
        ancestorBase
            .select(ruvia::db_expr::table_column("g", Group::column_name<"id">()))
            .select(ruvia::db_expr::table_column("g", Group::column_name<"parent_id">()))
            .from(Group::table_name(), "g")
            .where((ruvia::db_expr::table_column("g", Group::column_name<"id">()) == sql::uuid(parent->view())) && ruvia::db_expr::table_column("g", Group::column_name<"deleted_at">()).is_null());
        ruvia::db_query ancestorStep;
        ancestorStep
            .select(ruvia::db_expr::table_column("p", Group::column_name<"id">()))
            .select(ruvia::db_expr::table_column("p", Group::column_name<"parent_id">()))
            .from(Group::table_name(), "p")
            .join(ruvia::db_join_type::inner, "group_ancestors", "a", ruvia::db_expr::table_column("p", Group::column_name<"id">()) == ruvia::db_expr::table_column("a", Group::column_name<"parent_id">()))
            .where(ruvia::db_expr::table_column("p", Group::column_name<"deleted_at">()).is_null());
        ancestorBase.combine(ruvia::db_set_operation::union_, ancestorStep);

        const std::array<ruvia::borrowed_text, 2> ancestorColumns{ { "id", "parent_id" } };
        auto queryBuilder = db(c).template repository<Group>().query_builder("a");
        queryBuilder.with("group_ancestors", ancestorBase, { .recursive_ = true, .columns_ = ancestorColumns })
            .select({ { "id", ruvia::db_expr::table_column("a", "id").cast(ruvia::db_data_type::text) } })
            .from_cte("group_ancestors");
        const auto ancestors = co_await queryBuilder.get_raw_many();
        if (ancestors.empty()) {
            service::common::fail(18008, "上级分组不存在", 400);
        }
        for (const auto& row : ancestors) {
            if (row[0].template as<std::string_view>().value_or(std::string_view{}) == *currentId) {
                service::common::fail(18009, "上级分组不能是自身或其下级分组", 409);
            }
        }
    }

    static std::pair<ruvia::db_expr, ruvia::db_expr> registrationIdentityExpr(const ruvia::db_expr& registration);

    template <typename Context>
    ruvia::task<void> requireGroupOwner(Context& c, std::string_view ownerId) {
        if (c.userId == ownerId) {
            co_return;
        }
        if (!co_await service::auth::AuthService::isSuperAdmin(c, c.userId)) {
            service::common::fail(18015, "只能管理自己创建的设备分组", 403);
        }
    }

    // Change-feed ids come from producers outside this request; only UUIDs reach SQL casts.
    static std::vector<std::string> validIds(const std::vector<std::string>& ids);

    static ruvia::db_expr uuidList(const std::vector<std::string>& ids);

    static void restrictIds(auto& target, const ruvia::db_expr& column, const std::vector<std::string>& ids) {
        target.and_where(ruvia::db_expr::binary(column, ruvia::db_binary_operator::in, uuidList(ids)).is_true());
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
        currentDevice.select(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"group_id">()))
            .from(service::device::entities::DeviceEntity::table_name())
            .where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId));
        ruvia::db_query ancestor;
        ruvia::db_query ancestorRecursive;
        ancestor.select({ ruvia::db_expr::table_column("device_group", service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_expr::table_column("device_group", service::device::entities::DeviceGroupEntity::column_name<"parent_id">()), ruvia::db_expr::table_column("device_group", service::device::entities::DeviceGroupEntity::column_name<"name">()) })
            .from(service::device::entities::DeviceGroupEntity::table_name(), "device_group")
            .join(ruvia::db_join_type::inner, "current_device", "current_device", ruvia::db_expr::binary(ruvia::db_expr::table_column("current_device", service::device::entities::DeviceEntity::column_name<"group_id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("device_group", service::device::entities::DeviceGroupEntity::column_name<"id">())))
            .where(ruvia::db_expr::table_column("device_group", service::device::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
        ancestorRecursive
            .select({ ruvia::db_expr::table_column("parent", service::device::entities::DeviceGroupEntity::column_name<"id">()), ruvia::db_expr::table_column("parent", service::device::entities::DeviceGroupEntity::column_name<"parent_id">()), ruvia::db_expr::table_column("parent", service::device::entities::DeviceGroupEntity::column_name<"name">()) })
            .from(service::device::entities::DeviceGroupEntity::table_name(), "parent")
            .join(ruvia::db_join_type::inner, "ancestor_group", "child", ruvia::db_expr::binary(ruvia::db_expr::table_column("child", service::device::entities::DeviceGroupEntity::column_name<"parent_id">()), ruvia::db_binary_operator::equal, ruvia::db_expr::table_column("parent", service::device::entities::DeviceGroupEntity::column_name<"id">())))
            .where(ruvia::db_expr::table_column("parent", service::device::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null());
        ancestor.combine(ruvia::db_set_operation::union_all, ancestorRecursive);

        using Grant = service::auth::entities::ResourceGrantEntity;
        using Group = service::device::entities::DeviceGroupEntity;
        using User = service::user::entities::UserEntity;
        using Dept = service::dept::entities::DeptEntity;
        using Op = ruvia::db_binary_operator;

        const auto shareLevelExpr = [](const ruvia::db_expr& actionsCol) {
            return ruvia::db_expr::case_when(
                {
                    { ruvia::pg_expr::json_has_key(actionsCol, "control"), sql::text("operate") },
                    { ruvia::pg_expr::json_has_key(actionsCol, "write"), sql::text("operate") },
                },
                sql::text("view")
            );
        };
        const auto notManageSelf = ruvia::db_expr(ruvia::pg_expr::json_has_key(Grant::column<"actions">("access_grant").to_expr(), "manage")).is_false();
        const auto notInheritedManage = ruvia::db_expr(ruvia::pg_expr::json_has_key(Grant::column<"actions">("group_access").to_expr(), "manage")).is_false();

        ruvia::db_query direct;
        const auto directIsUser = ruvia::db_expr::binary(Grant::column<"subject_type">("access_grant").to_expr(), Op::equal, ruvia::db_expr::value("user"));
        const auto directSubjectType = ruvia::db_expr::case_when({ { directIsUser, sql::text("user") } }, sql::text("department"));
        const auto directName = ruvia::db_expr::case_when(
            { { directIsUser, ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(User::column<"nickname">("target_user").to_expr(), ruvia::db_expr::value("")), User::column<"username">("target_user").to_expr(), ruvia::db_expr::value("已删除用户") }) } },
            ruvia::db_expr::coalesce({ Dept::column<"name">("target_department").to_expr(), ruvia::db_expr::value("已删除部门") })
        );
        direct
            .select({ sql::text(Grant::column<"id">("access_grant").to_expr()), directSubjectType, sql::text(Grant::column<"subject_id">("access_grant").to_expr()), directName, shareLevelExpr(Grant::column<"actions">("access_grant").to_expr()), sql::text("device"), sql::text(""), sql::text(""), sql::boolean(false), ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"created_at">("access_grant").to_expr() }), ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"updated_at">("access_grant").to_expr() }) })
            .from(Grant::table_name(), "access_grant")
            .join(ruvia::db_join_type::left, User::table_name(), "target_user", directIsUser.is_true() && (User::column<"id">("target_user").to_expr() == Grant::column<"subject_id">("access_grant").to_expr()))
            .join(ruvia::db_join_type::left, Dept::table_name(), "target_department", (!directIsUser.is_true()) && (Dept::column<"id">("target_department").to_expr() == Grant::column<"subject_id">("access_grant").to_expr()))
            .where(Grant::column<"resource_type">("access_grant").to_expr() == ruvia::db_expr::value("device"))
            .and_where(Grant::column<"resource_id">("access_grant").to_expr() == ruvia::db_expr::value(deviceId))
            .and_where(notManageSelf);

        ruvia::db_query inherited;
        const auto inheritedIsUser = ruvia::db_expr::binary(Grant::column<"subject_type">("group_access").to_expr(), Op::equal, ruvia::db_expr::value("user"));
        const auto inheritedSubjectType = ruvia::db_expr::case_when({ { inheritedIsUser, sql::text("user") } }, sql::text("department"));
        const auto inheritedName = ruvia::db_expr::case_when(
            { { inheritedIsUser, ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(User::column<"nickname">("inherited_user").to_expr(), ruvia::db_expr::value("")), User::column<"username">("inherited_user").to_expr(), ruvia::db_expr::value("已删除用户") }) } },
            ruvia::db_expr::coalesce({ Dept::column<"name">("inherited_department").to_expr(), ruvia::db_expr::value("已删除部门") })
        );
        inherited
            .select({ sql::text(Grant::column<"id">("group_access").to_expr()), inheritedSubjectType, sql::text(Grant::column<"subject_id">("group_access").to_expr()), inheritedName, shareLevelExpr(Grant::column<"actions">("group_access").to_expr()), sql::text("group"), sql::text(Group::column<"id">("ancestor").to_expr()), Group::column<"name">("ancestor").to_expr(), sql::boolean(true), ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"created_at">("group_access").to_expr() }), ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"updated_at">("group_access").to_expr() }) })
            .from(Grant::table_name(), "group_access")
            .join(ruvia::db_join_type::inner, "ancestor_group", "ancestor", ruvia::db_expr::binary(sql::text(Group::column<"id">("ancestor").to_expr()), Op::equal, Grant::column<"resource_id">("group_access").to_expr()))
            .join(ruvia::db_join_type::left, User::table_name(), "inherited_user", inheritedIsUser.is_true() && (User::column<"id">("inherited_user").to_expr() == Grant::column<"subject_id">("group_access").to_expr()))
            .join(ruvia::db_join_type::left, Dept::table_name(), "inherited_department", (!inheritedIsUser.is_true()) && (Dept::column<"id">("inherited_department").to_expr() == Grant::column<"subject_id">("group_access").to_expr()))
            .where(Grant::column<"resource_type">("group_access").to_expr() == ruvia::db_expr::value("device_group"))
            .and_where(notInheritedManage);
        direct.combine(ruvia::db_set_operation::union_all, inherited);
        auto queryBuilder = db(c).template repository<Grant>().query_builder("device_share");

        const std::array<ruvia::borrowed_text, 3> sourceColumns8{ { "id", "parent_id", "name" } };
        const std::array<ruvia::borrowed_text, 11> sourceColumns9{ { "id", "subject_type", "subject_id", "subject_name", "access_level", "source_type", "source_group_id", "source_group_name", "inherited", "created_at", "updated_at" } };
        queryBuilder.with("current_device", currentDevice).with("ancestor_group", ancestor, { .recursive_ = true, .columns_ = sourceColumns8 }).with("device_share", direct, { .columns_ = sourceColumns9 });
        queryBuilder.select({ { "id", ruvia::db_expr::table_column("device_share", "id") }, { "subject_type", ruvia::db_expr::table_column("device_share", "subject_type") }, { "subject_id", ruvia::db_expr::table_column("device_share", "subject_id") }, { "subject_name", ruvia::db_expr::table_column("device_share", "subject_name") }, { "access_level", ruvia::db_expr::table_column("device_share", "access_level") }, { "source_type", ruvia::db_expr::table_column("device_share", "source_type") }, { "source_group_id", ruvia::db_expr::table_column("device_share", "source_group_id") }, { "source_group_name", ruvia::db_expr::table_column("device_share", "source_group_name") }, { "inherited", ruvia::db_expr::table_column("device_share", "inherited") }, { "created_at", ruvia::db_expr::table_column("device_share", "created_at") }, { "updated_at", ruvia::db_expr::table_column("device_share", "updated_at") } }).from_cte("device_share").order_by(ruvia::db_expr::table_column("device_share", kSubjectTypeColumn)).add_order_by(ruvia::db_expr::table_column("device_share", kSubjectNameColumn)).add_order_by(ruvia::db_expr::table_column("device_share", kInheritedColumn)).add_order_by(ruvia::db_expr::table_column("device_share", "id"));
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceShareItemDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"subjectType">(row[1].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"subjectId">(row[2].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"subjectName">(row[3].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"accessLevel">(row[4].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"sourceType">(row[5].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"sourceGroupId">(row[6].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"sourceGroupName">(row[7].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"inherited">(row[8].template as<bool>().value_or(false))
                .template set<"createdAt">(row[9].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"updatedAt">(row[10].template as<std::string_view>().value_or(std::string_view{}));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceShareTargetDto>> targets(Context& c, std::string_view deviceId) {
        (void)co_await DeviceAccessService::instance().require(c, deviceId, DeviceAccessLevel::owner, c.userId);
        ruvia::db_query owner;
        owner.select(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_by">()))
            .from(service::device::entities::DeviceEntity::table_name())
            .where(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId))
            .limit(1);
        co_return co_await loadShareTargets(c, owner);
    }

    template <typename Context>
    ruvia::task<void> replace(Context& c, std::string_view deviceId, const ReplaceDeviceSharesBody& body) {
        auto decision =
            co_await DeviceAccessService::instance().require(c, deviceId, DeviceAccessLevel::owner, c.userId);
        auto shares = normalize(body);

        co_await db(c).in_transaction([&c, deviceId, &decision, &shares](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            auto deviceQueryBuilder = transaction.template repository<service::device::entities::DeviceEntity>().query_builder();
            deviceQueryBuilder.select({ { "created_by", sql::text(ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"id">()) == sql::uuid(deviceId)) && ruvia::db_expr::column(service::device::entities::DeviceEntity::column_name<"deleted_at">()).is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
            const auto deviceRows = co_await deviceQueryBuilder.get_raw_many();
            if (deviceRows.empty()) {
                service::common::fail(18001, "设备不存在", 404);
            }
            const std::string ownerId(deviceRows.front()[0].template as<std::string_view>().value_or(std::string_view{}));

            co_await validateTargets(transaction, shares, ownerId);

            using Grant = service::auth::entities::ResourceGrantEntity;
            auto removeBuilder = transaction.template repository<Grant>().delete_builder();
            removeBuilder.where(Grant::column<"resource_type">() == "device")
                .and_where(Grant::column<"resource_id">() == deviceId)
                .and_where(ruvia::db_expr(ruvia::pg_expr::json_has_key(Grant::column<"actions">().to_expr(), "manage")).is_false());
            (void)co_await removeBuilder.execute();
            for (const auto& share : shares) {
                const std::string subjectType = share.subjectType == "user" ? "user" : "dept";
                const std::string actionsJson =
                    share.accessLevel == "operate" ? R"(["read","control"])" : R"(["read"])";
                const auto grantId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
                const std::array<std::string_view, 7> insertColumns{ Grant::column_name<"id">(), Grant::column_name<"subject_type">(), Grant::column_name<"subject_id">(), Grant::column_name<"resource_type">(), Grant::column_name<"resource_id">(), Grant::column_name<"actions">(), Grant::column_name<"created_by">() };
                auto insertBuilder = transaction.template repository<Grant>().insert_builder();
                ruvia::db_values_builder insertValues(insertColumns);
                insertValues.row({ sql::uuid(grantId), ruvia::db_expr::value(subjectType), sql::uuid(share.subjectId), ruvia::db_expr::value("device"), ruvia::db_expr::value(deviceId), ruvia::db_expr::value(actionsJson).cast(ruvia::db_data_type::jsonb), sql::uuid(decision.actor.userId) });
                const std::array<ruvia::borrowed_text, 4> conflictCols{ { "subject_type", "subject_id", "resource_type", "resource_id" } };
                const std::array<ruvia::db_assignment, 2> updateCols{ {
                    { Grant::column_name<"actions">(), ruvia::db_expr::value(actionsJson).cast(ruvia::db_data_type::jsonb) },
                    { Grant::column_name<"updated_at">(), ruvia::db_expr::now() },
                } };
                insertBuilder.insert_from(insertColumns, insertValues.query())
                    .on_conflict({ .conflict_target_ = conflictCols, .update_set_ = updateCols });
                (void)co_await insertBuilder.execute();
            }
            const auto auditId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
            const auto shareCount = static_cast<std::int64_t>(shares.size());
            const std::array<std::string_view, 7> auditColumns{ service::device::entities::SecurityAuditLogEntity::column_name<"id">(), service::device::entities::SecurityAuditLogEntity::column_name<"actor_user_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"action">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_type">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"outcome">(), service::device::entities::SecurityAuditLogEntity::column_name<"details">() };
            auto auditBuilder = transaction.template repository<service::device::entities::SecurityAuditLogEntity>().insert_builder();
            ruvia::db_values_builder auditValues(auditColumns);
            auditValues.row({ sql::uuid(auditId), sql::uuid(decision.actor.userId), ruvia::db_expr::value("device.share.replace"), ruvia::db_expr::value("device"), sql::uuid(deviceId), ruvia::db_expr::value("success"), ruvia::pg_expr::jsonb_build_object({ sql::text("share_count"), ruvia::db_expr::value(shareCount).cast(ruvia::db_data_type::integer) }) });
            auditBuilder.insert_from(auditColumns, auditValues.query());
            (void)co_await auditBuilder.execute();
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceShareItemDto>> listGroup(Context& c, std::string_view groupId) {
        (void)co_await DeviceAccessService::instance().requireGroupOwner(c, groupId, c.userId);
        using Grant = service::auth::entities::ResourceGrantEntity;
        using Group = service::device::entities::DeviceGroupEntity;
        using User = service::user::entities::UserEntity;
        using Dept = service::dept::entities::DeptEntity;
        using Op = ruvia::db_binary_operator;

        const auto isUser = ruvia::db_expr::binary(Grant::column<"subject_type">("access_grant").to_expr(), Op::equal, ruvia::db_expr::value("user"));
        const auto subjectType = ruvia::db_expr::case_when({ { isUser, sql::text("user") } }, sql::text("department"));
        const auto subjectName = ruvia::db_expr::case_when({ { isUser, ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(User::column<"nickname">("target_user").to_expr(), ruvia::db_expr::value("")), User::column<"username">("target_user").to_expr(), ruvia::db_expr::value("已删除用户") }) } }, ruvia::db_expr::coalesce({ Dept::column<"name">("target_department").to_expr(), ruvia::db_expr::value("已删除部门") }));
        const auto accessLevelExpr = ruvia::db_expr::case_when(
            {
                { ruvia::pg_expr::json_has_key(Grant::column<"actions">("access_grant").to_expr(), "control"), sql::text("operate") },
                { ruvia::pg_expr::json_has_key(Grant::column<"actions">("access_grant").to_expr(), "write"), sql::text("operate") },
            },
            sql::text("view")
        );
        auto queryBuilder = db(c).template repository<Grant>().query_builder("access_grant");
        queryBuilder.select({ { "id", sql::text(Grant::column<"id">("access_grant").to_expr()) }, { "value1", subjectType }, { "user_id", sql::text(Grant::column<"subject_id">("access_grant").to_expr()) }, { "value3", subjectName }, { "access_level", accessLevelExpr }, { "value5", sql::text("group") }, { "value6", sql::text(Group::column<"id">("target_group").to_expr()) }, { "name", Group::column<"name">("target_group").to_expr() }, { "value8", sql::boolean(false) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"created_at">("access_grant").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"updated_at">("access_grant").to_expr() }) } })
            .template join<Group>(ruvia::db_join_type::inner, "target_group", sql::text(Group::column<"id">("target_group").to_expr()) == Grant::column<"resource_id">("access_grant").to_expr())
            .template join<User>(ruvia::db_join_type::left, "target_user", isUser.is_true() && ruvia::db_expr::binary(User::column<"id">("target_user").to_expr(), Op::equal, Grant::column<"subject_id">("access_grant").to_expr()).is_true())
            .template join<Dept>(ruvia::db_join_type::left, "target_department", (!isUser.is_true()) && ruvia::db_expr::binary(Dept::column<"id">("target_department").to_expr(), Op::equal, Grant::column<"subject_id">("access_grant").to_expr()).is_true())
            .where(Grant::column<"resource_type">("access_grant").to_expr() == ruvia::db_expr::value("device_group"))
            .and_where(Grant::column<"resource_id">("access_grant").to_expr() == ruvia::db_expr::value(groupId))
            .and_where(ruvia::db_expr(ruvia::pg_expr::json_has_key(Grant::column<"actions">("access_grant").to_expr(), "manage")).is_false())
            .order_by(subjectType)
            .add_order_by(subjectName)
            .add_order_by(Grant::column<"id">("access_grant").to_expr());
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceShareItemDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"subjectType">(row[1].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"subjectId">(row[2].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"subjectName">(row[3].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"accessLevel">(row[4].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"sourceType">(row[5].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"sourceGroupId">(row[6].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"sourceGroupName">(row[7].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"inherited">(false)
                .template set<"createdAt">(row[9].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"updatedAt">(row[10].template as<std::string_view>().value_or(std::string_view{}));
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<DeviceShareTargetDto>> groupTargets(Context& c, std::string_view groupId) {
        (void)co_await DeviceAccessService::instance().requireGroupOwner(c, groupId, c.userId);
        ruvia::db_query owner;
        owner.select(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_by">()))
            .from(service::device::entities::DeviceGroupEntity::table_name())
            .where(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(groupId))
            .limit(1);
        co_return co_await loadShareTargets(c, owner);
    }

    template <typename Context>
    ruvia::task<void> replaceGroup(Context& c, std::string_view groupId, const ReplaceDeviceSharesBody& body) {
        auto actor = co_await DeviceAccessService::instance().requireGroupOwner(c, groupId, c.userId);
        auto shares = normalize(body);
        co_await db(c).in_transaction([&c, groupId, &actor, &shares](ruvia::db_transaction& transaction) -> ruvia::task<void> {
            co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kAcquisitionConfiguration);
            auto groupQueryBuilder = transaction.template repository<service::device::entities::DeviceGroupEntity>().query_builder();
            groupQueryBuilder.select({ { "created_by", sql::text(ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"created_by">())) } }).where((ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"id">()) == sql::uuid(groupId)) && ruvia::db_expr::column(service::device::entities::DeviceGroupEntity::column_name<"deleted_at">()).is_null()).lock({ .mode_ = ruvia::db_row_lock::update });
            const auto groupRows = co_await groupQueryBuilder.get_raw_many();
            if (groupRows.empty()) {
                service::common::fail(18007, "设备分组不存在", 404);
            }
            co_await validateTargets(transaction, shares, groupRows.front()[0].template as<std::string_view>().value_or(std::string_view{}));

            using Grant = service::auth::entities::ResourceGrantEntity;
            auto removeBuilder = transaction.template repository<Grant>().delete_builder();
            removeBuilder.where(Grant::column<"resource_type">() == "device_group")
                .and_where(Grant::column<"resource_id">() == groupId)
                .and_where(ruvia::db_expr(ruvia::pg_expr::json_has_key(Grant::column<"actions">().to_expr(), "manage")).is_false());
            (void)co_await removeBuilder.execute();
            for (const auto& share : shares) {
                const std::string subjectType = share.subjectType == "user" ? "user" : "dept";
                const std::string actionsJson =
                    share.accessLevel == "operate" ? R"(["read","control"])" : R"(["read"])";
                const auto grantId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
                const std::array<std::string_view, 7> insertColumns{ Grant::column_name<"id">(), Grant::column_name<"subject_type">(), Grant::column_name<"subject_id">(), Grant::column_name<"resource_type">(), Grant::column_name<"resource_id">(), Grant::column_name<"actions">(), Grant::column_name<"created_by">() };
                auto insertBuilder = transaction.template repository<Grant>().insert_builder();
                ruvia::db_values_builder insertValues(insertColumns);
                insertValues.row({ sql::uuid(grantId), ruvia::db_expr::value(subjectType), sql::uuid(share.subjectId), ruvia::db_expr::value("device_group"), ruvia::db_expr::value(groupId), ruvia::db_expr::value(actionsJson).cast(ruvia::db_data_type::jsonb), sql::uuid(actor.userId) });
                const std::array<ruvia::borrowed_text, 4> conflictCols{ { "subject_type", "subject_id", "resource_type", "resource_id" } };
                const std::array<ruvia::db_assignment, 2> updateCols{ {
                    { Grant::column_name<"actions">(), ruvia::db_expr::value(actionsJson).cast(ruvia::db_data_type::jsonb) },
                    { Grant::column_name<"updated_at">(), ruvia::db_expr::now() },
                } };
                insertBuilder.insert_from(insertColumns, insertValues.query())
                    .on_conflict({ .conflict_target_ = conflictCols, .update_set_ = updateCols });
                (void)co_await insertBuilder.execute();
            }
            const auto auditId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
            const auto shareCount = static_cast<std::int64_t>(shares.size());
            const std::array<std::string_view, 7> auditColumns{ service::device::entities::SecurityAuditLogEntity::column_name<"id">(), service::device::entities::SecurityAuditLogEntity::column_name<"actor_user_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"action">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_type">(), service::device::entities::SecurityAuditLogEntity::column_name<"resource_id">(), service::device::entities::SecurityAuditLogEntity::column_name<"outcome">(), service::device::entities::SecurityAuditLogEntity::column_name<"details">() };
            auto auditBuilder = transaction.template repository<service::device::entities::SecurityAuditLogEntity>().insert_builder();
            ruvia::db_values_builder auditValues(auditColumns);
            auditValues.row({ sql::uuid(auditId), sql::uuid(actor.userId), ruvia::db_expr::value("device_group.share.replace"), ruvia::db_expr::value("device_group"), sql::uuid(groupId), ruvia::db_expr::value("success"), ruvia::pg_expr::jsonb_build_object({ sql::text("share_count"), ruvia::db_expr::value(shareCount).cast(ruvia::db_data_type::integer) }) });
            auditBuilder.insert_from(auditColumns, auditValues.query());
            (void)co_await auditBuilder.execute();
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

  private:
    template <typename Context>
    static ruvia::task<ruvia::boxed_array<DeviceShareTargetDto>> loadShareTargets(Context& c, const ruvia::db_query& owner) {
        ruvia::db_query users;
        users.select({ sql::text("user"), sql::text(ruvia::db_expr::table_column("target", service::user::entities::UserEntity::column_name<"id">())), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(ruvia::db_expr::table_column("target", service::user::entities::UserEntity::column_name<"nickname">()), ruvia::db_expr::value("")), ruvia::db_expr::table_column("target", service::user::entities::UserEntity::column_name<"username">()) }) })
            .from(service::user::entities::UserEntity::table_name(), "target")
            .where((ruvia::db_expr::table_column("target", service::user::entities::UserEntity::column_name<"status">()) == ruvia::db_expr::value("enabled")) && ruvia::db_expr::table_column("target", service::user::entities::UserEntity::column_name<"deleted_at">()).is_null() && (ruvia::db_expr::table_column("target", service::user::entities::UserEntity::column_name<"id">()) != ruvia::db_expr::subquery(owner)));
        ruvia::db_query departments;
        departments.select({ sql::text("department"), sql::text(ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"id">())), ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"name">()) })
            .from(service::dept::entities::DeptEntity::table_name(), "department")
            .where((ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"status">()) == ruvia::db_expr::value("enabled")) && ruvia::db_expr::table_column("department", service::dept::entities::DeptEntity::column_name<"deleted_at">()).is_null());
        users.combine(ruvia::db_set_operation::union_all, departments);
        const std::array<ruvia::borrowed_text, 3> sourceColumns{ { "subject_type", "subject_id", "subject_name" } };
        auto queryBuilder = db(c).template repository<service::user::entities::UserEntity>().query_builder("share_target");
        queryBuilder.with("share_target", users, { .columns_ = sourceColumns })
            .select({ { "subject_type", ruvia::db_expr::table_column("share_target", "subject_type") }, { "subject_id", ruvia::db_expr::table_column("share_target", "subject_id") }, { "subject_name", ruvia::db_expr::table_column("share_target", "subject_name") } })
            .from_cte("share_target")
            .order_by(ruvia::db_expr::table_column("share_target", kSubjectTypeColumn))
            .add_order_by(ruvia::db_expr::table_column("share_target", kSubjectNameColumn))
            .add_order_by(ruvia::db_expr::table_column("share_target", kSubjectIdColumn));
        const auto rows = co_await queryBuilder.get_raw_many();
        ruvia::boxed_array<DeviceShareTargetDto> result{};
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.template set<"subjectType">(row[0].template as<std::string_view>().value_or(std::string_view{})).template set<"subjectId">(row[1].template as<std::string_view>().value_or(std::string_view{})).template set<"subjectName">(row[2].template as<std::string_view>().value_or(std::string_view{}));
        }
        co_return result;
    }

    struct NormalizedShare final {
        std::string subjectType;
        std::string subjectId;
        std::string accessLevel;
    };

    static std::vector<NormalizedShare> normalize(const ReplaceDeviceSharesBody& body);

    static ruvia::task<void> validateTargets(ruvia::db_transaction& transaction, const std::vector<NormalizedShare>& shares, std::string_view ownerId);
};

} // namespace service::device
