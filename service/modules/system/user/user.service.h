#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/message_live.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/modules/system/auth/auth.entity.h"
#include "service/modules/system/dept/dept.entity.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/role/role.types.h"
#include "service/modules/system/user/user.entity.h"
#include "service/modules/system/user/user.error.h"
#include "service/modules/system/user/user.types.h"
#include "service/utils/log.h"
#include "service/utils/password.h"
#include "service/utils/uuid.h"

namespace service::user {

namespace sql = service::common::database;

class UserService {
  public:
    static UserService& instance() {
        thread_local UserService service;
        return service;
    }

    template <typename Context>
    ruvia::task<UserPageDataDto> list(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string_view> keyword, std::optional<std::string_view> status) {
        page = (std::max)(std::int64_t{ 1 }, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
        if (page - 1 > (std::numeric_limits<std::int64_t>::max)() / pageSize) {
            service::common::fail(service::common::kBadRequestErrorCode, "分页超出允许范围", 400);
        }
        ruvia::db_find_options options;
        options.where_ = entities::UserEntity::column<"deleted_at">().is_null();
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + std::string(*keyword) + "%";
            options.where_ =
                std::move(options.where_) && (ruvia::pg_column<entities::UserEntity, "username">().ilike(pattern) || ruvia::pg_column<entities::UserEntity, "nickname">().ilike(pattern) || ruvia::pg_column<entities::UserEntity, "email">().ilike(pattern));
        }
        if (status && (*status == "enabled" || *status == "disabled")) {
            options.where_ = std::move(options.where_) && entities::UserEntity::column<"status">() == *status;
        }
        const auto total = static_cast<std::int64_t>(
            co_await db(c).template repository<entities::UserEntity>().count(options)
        );
        auto query = userSelect(c);
        query.where(options.where_)
            .order_by(ruvia::db_expr::column(entities::UserEntity::column_name<"id">()), ruvia::order_direction::desc)
            .limit(pageSize)
            .offset((page - 1) * pageSize);
        const auto rows = co_await query.template get_many<entities::UserDetails>();

        ruvia::boxed_array<UserItemDto> users;
        for (const auto& row : rows) {
            auto& item = users.emplace_back();
            fillBase(item, row);
            item.set<"roles">(co_await loadRoles(c, item.get<"id">()->view()));
        }
        UserPageDataDto result;
        result.set<"list">(std::move(users))
            .template set<"total">(total)
            .template set<"page">(page)
            .template set<"pageSize">(pageSize)
            .template set<"totalPages">(total == 0 ? 0 : (total + pageSize - 1) / pageSize);
        co_return result;
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<UserOptionDto>> options(Context& c, std::optional<std::string_view> keyword) {
        auto where = entities::UserEntity::column<"deleted_at">().is_null() &&
            entities::UserEntity::column<"status">() == "enabled";
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + std::string(*keyword) + "%";
            where = std::move(where) && (ruvia::pg_column<entities::UserEntity, "username">().ilike(pattern) || ruvia::pg_column<entities::UserEntity, "nickname">().ilike(pattern));
        }
        ruvia::db_find_options options;
        options.where_ = std::move(where);

        const std::array<ruvia::db_order_term, 1> findOrder1{ { { entities::UserEntity::column<"username">() } } };
        options.order_ = findOrder1;
        options.limit_ = 100;
        const auto rows = co_await db(c).template repository<entities::UserEntity>().find(options);
        ruvia::boxed_array<UserOptionDto> result;
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.set<"id">(row.template get<"id">())
                .template set<"username">(row.template get<"username">())
                .template set<"nickname">(row.template is_null<"nickname">() ? std::string_view{} : row.template get<"nickname">());
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> create(Context& c, const CreateUserBody& body, std::string_view operatorId) {
        const auto username = body.get<"username">().view();
        ruvia::db_find_options exists;
        exists.where_ = entities::UserEntity::column<"username">() == username &&
            entities::UserEntity::column<"deleted_at">().is_null();
        if (co_await db(c).template repository<entities::UserEntity>().exists(exists)) {
            service::common::fail(12002, "用户名已存在", 409);
        }
        co_await validateRoles(c, body.get<"roleIds">(), operatorId);
        co_await validateDepartment(c, body.get<"departmentId">());

        const std::string passwordHash =
            co_await service::utils::hashPasswordAsync(c.worker(), std::string(body.get<"password">().view()), c.stop_token());
        const auto nickname =
            body.get<"nickname">() ? body.get<"nickname">()->view() : std::string_view{};
        const auto phone =
            body.get<"phone">() ? body.get<"phone">()->view() : std::string_view{};
        const auto email =
            body.get<"email">() ? body.get<"email">()->view() : std::string_view{};
        const auto status =
            body.get<"status">() ? body.get<"status">()->view() : std::string_view{ "enabled" };
        const auto departmentId =
            body.get<"departmentId">() ? body.get<"departmentId">()->view() : std::string_view{};
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        entities::UserEntity user;
        user.set<"id">(id);
        user.set<"username">(username);
        user.set<"password_hash">(passwordHash);
        user.set<"status">(status);
        if (nickname.empty()) {
            user.set_null<"nickname">();
        } else {
            user.set<"nickname">(nickname);
        }
        if (phone.empty()) {
            user.set_null<"phone">();
        } else {
            user.set<"phone">(phone);
        }
        if (email.empty()) {
            user.set_null<"email">();
        } else {
            user.set<"email">(email);
        }
        if (departmentId.empty()) {
            user.set_null<"department_id">();
        } else {
            user.set<"department_id">(departmentId);
        }
        co_await db(c).in_transaction([&c, &user, &id, &body](ruvia::db_transaction& tx) -> ruvia::task<void> {
            (void)co_await tx.repository<entities::UserEntity>().insert(user);
            co_await replaceRoles(tx, id, body.get<"roleIds">(), c.template worker_state<service::common::UuidV7State>());
        });
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const UpdateUserBody& body, std::string_view operatorId) {
        ruvia::db_find_options options;
        options.where_ = sql::activeId<entities::UserEntity>(id);
        const auto existing = co_await db(c).template repository<entities::UserEntity>().find_first(options);
        if (!existing) {
            service::common::fail(12001, "用户不存在", 404);
        }
        const std::string username(existing->template get<"username">());
        co_await ensureTargetManageable(c, operatorId, id, username);
        if (username == "admin" && body.get<"status">() &&
            body.get<"status">()->view() != "enabled") {
            service::common::fail(12003, "内置管理员不能被禁用", 400);
        }
        if (body.get<"roleIds">()) {
            co_await validateRoles(c, *body.get<"roleIds">(), operatorId);
            if (username == "admin" && !co_await containsSuperadmin(c, *body.get<"roleIds">())) {
                service::common::fail(12003, "不能移除内置管理员的超级管理员角色", 400);
            }
        }
        if (body.is_present<"departmentId">() && !body.is_null<"departmentId">()) {
            co_await validateDepartment(c, body.get<"departmentId">());
        }

        std::vector<ruvia::db_assignment> changes;
        bool changed = false;
        auto append = [&](std::string_view column, std::string_view value) {
            changes.push_back({ column, ruvia::db_expr::value(value) });
            changed = true;
        };
        auto appendNullable = [&](std::string_view column, bool isNull, const std::optional<ruvia::string>& value) {
            if (isNull || !value) {
                changes.push_back({ column, ruvia::db_expr::null() });
            } else {
                changes.push_back({ column, ruvia::db_expr::value(value->view()) });
            }
            changed = true;
        };
        if (body.is_present<"nickname">()) {
            appendNullable(entities::UserEntity::column_name<"nickname">(), body.is_null<"nickname">(), body.get<"nickname">());
        }
        if (body.is_present<"phone">()) {
            appendNullable(entities::UserEntity::column_name<"phone">(), body.is_null<"phone">(), body.get<"phone">());
        }
        if (body.is_present<"email">()) {
            appendNullable(entities::UserEntity::column_name<"email">(), body.is_null<"email">(), body.get<"email">());
        }
        if (body.get<"status">()) {
            append(entities::UserEntity::column_name<"status">(), body.get<"status">()->view());
        }
        if (body.get<"password">()) {
            append(entities::UserEntity::column_name<"password_hash">(), co_await service::utils::hashPasswordAsync(c.worker(), std::string(body.get<"password">()->view()), c.stop_token()));
        }
        if (body.is_present<"departmentId">()) {
            if (body.is_null<"departmentId">() || !body.get<"departmentId">() || body.get<"departmentId">()->view().empty()) {
                changes.push_back({ entities::UserEntity::column_name<"department_id">(), ruvia::db_expr::null() });
            } else {
                changes.push_back({ entities::UserEntity::column_name<"department_id">(), ruvia::db_expr::value(body.get<"departmentId">()->view()).cast(ruvia::db_data_type::uuid) });
            }
            changed = true;
        }
        const bool securityRelevantChange = body.get<"password">().has_value() ||
            (body.get<"status">().has_value() && body.get<"status">()->view() != "enabled");
        if (securityRelevantChange) {
            changes.push_back({
                entities::UserEntity::column_name<"token_version">(),
                ruvia::db_expr::binary(ruvia::db_expr::column(entities::UserEntity::column_name<"token_version">()), ruvia::db_binary_operator::add, ruvia::db_expr::value(std::int64_t{ 1 })),
            });
            changed = true;
        }
        if (!changed && !body.get<"roleIds">()) {
            co_return;
        }
        if (changed) {
            changes.push_back({ entities::UserEntity::column_name<"updated_at">(), ruvia::db_expr::now() });
        }
        co_await db(c).in_transaction([&c, id, &changes, &body, securityRelevantChange](ruvia::db_transaction& tx) -> ruvia::task<void> {
            if (!changes.empty()) {
                (void)co_await tx.repository<entities::UserEntity>().update(entities::UserEntity::column<"id">() == id, changes);
            }
            if (body.get<"roleIds">()) {
                co_await replaceRoles(tx, id, *body.get<"roleIds">(), c.template worker_state<service::common::UuidV7State>());
            }
            if (securityRelevantChange) {
                co_await revokeUserSessions(tx, id);
            }
        });
        if (securityRelevantChange) {
            co_await publishUserRevocation(c, id);
        }
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    ruvia::task<void> remove(Context& c, std::string_view id, std::string_view operatorId) {
        if (id == operatorId) {
            service::common::fail(12004, "不能删除当前登录用户", 400);
        }
        ruvia::db_find_options options;
        options.where_ = sql::activeId<entities::UserEntity>(id);
        const auto user = co_await db(c).template repository<entities::UserEntity>().find_first(options);
        if (!user) {
            service::common::fail(12001, "用户不存在", 404);
        }
        const std::string username(user->template get<"username">());
        if (username == "admin") {
            service::common::fail(12004, "内置管理员不能删除", 400);
        }
        co_await ensureTargetManageable(c, operatorId, id, username);
        co_await db(c).in_transaction([id](ruvia::db_transaction& tx) -> ruvia::task<void> {
            const ruvia::db_assignment deletionChanges[]{
                { "token_version", ruvia::db_expr::binary(ruvia::db_expr::column(entities::UserEntity::column_name<"token_version">()), ruvia::db_binary_operator::add, ruvia::db_expr::value(std::int64_t{ 1 })) },
                { "deleted_at", ruvia::db_expr::now() },
                { "updated_at", ruvia::db_expr::now() }
            };
            (void)co_await tx.repository<entities::UserEntity>().update(
                entities::UserEntity::column<"id">() == id,
                deletionChanges
            );
            co_await revokeUserSessions(tx, id);
        });
        co_await publishUserRevocation(c, id);
        co_await service::system::OutboxService::notifyCommitted(c);
    }

  private:
    template <typename Context>
    static ruvia::task<void> publishUserRevocation(Context& c, std::string_view userId) {
        try {
            const auto& identity = c.template worker_state<std::optional<service::common::WorkerIdentity>>();
            if (!identity) {
                co_return;
            }
            const auto payload = service::message::live::encodeAuthRevoke("user", userId);
            (void)co_await redis(c).command("PUBLISH", service::message::live::authRevokeChannel(identity->channels), payload);
            (void)co_await redis(c).command("PUBLISH", service::message::live::channel(identity->channels, service::message::live::topic::kAuth), userId);
        } catch (const std::exception& error) {
            LOG_WARN << "publish user auth revocation failed: " << error.what();
        }
    }

    template <typename Context>
    static ruvia::db_query_builder<entities::UserEntity> userSelect(Context& c) {
        using entities::UserEntity;
        auto query = db(c).template repository<UserEntity>().query_builder("u");
        query.select({ { "id", UserEntity::column<"id">().with_alias("u").to_expr() }, { "username", UserEntity::column<"username">().with_alias("u").to_expr() }, { "nickname", ruvia::db_expr::coalesce({ UserEntity::column<"nickname">().with_alias("u").to_expr().cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) }, { "phone", ruvia::db_expr::coalesce({ UserEntity::column<"phone">().with_alias("u").to_expr().cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) }, { "email", ruvia::db_expr::coalesce({ UserEntity::column<"email">().with_alias("u").to_expr().cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) }, { "status", UserEntity::column<"status">().with_alias("u").to_expr() }, { "department_id", ruvia::db_expr::coalesce({ UserEntity::column<"department_id">().with_alias("u").to_expr().cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) }, { "department_name", ruvia::db_expr::coalesce({ service::dept::entities::DeptEntity::column<"name">().with_alias("d").to_expr().cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { UserEntity::column<"created_at">().with_alias("u").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { UserEntity::column<"updated_at">().with_alias("u").to_expr() }) } });
        query.template join<service::dept::entities::DeptEntity>(ruvia::db_join_type::left, "d", service::dept::entities::DeptEntity::column<"id">().with_alias("d") == UserEntity::column<"department_id">().with_alias("u"));
        return query;
    }

    static void fillBase(UserItemDto& item, const entities::UserDetails& row) {
        item.set<"id">(row.template get<"id">());
        item.set<"username">(row.template get<"username">());
        item.set<"nickname">(row.template get<"nickname">());
        item.set<"phone">(row.template get<"phone">());
        item.set<"email">(row.template get<"email">());
        item.set<"status">(row.template get<"status">());
        item.set<"departmentId">(row.template get<"department_id">());
        item.set<"departmentName">(row.template get<"department_name">());
        item.set<"createdAt">(row.template get<"created_at">());
        item.set<"updatedAt">(row.template get<"updated_at">());
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<service::role::RoleOptionDto>>
    loadRoles(Context& c, std::string_view userId) {
        auto query = db(c).template repository<service::role::entities::RoleEntity>().query_builder("r");
        query.select({ { "id" }, { "name" }, { "code" } })
            .template join<entities::UserRoleEntity>(ruvia::db_join_type::inner, "ur", entities::UserRoleEntity::column<"role_id">().with_alias("ur").to_expr() == service::role::entities::RoleEntity::column<"id">().with_alias("r").to_expr())
            .where(entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr() == userId)
            .and_where(service::role::entities::RoleEntity::column<"deleted_at">().is_null())
            .order_by(ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"id">()));
        const auto rows = co_await query.get_many();
        ruvia::boxed_array<service::role::RoleOptionDto> roles;
        for (const auto& row : rows) {
            auto& role = roles.emplace_back();
            role.set<"id">(row.template get<"id">())
                .template set<"name">(row.template get<"name">())
                .template set<"code">(row.template get<"code">());
        }
        co_return roles;
    }

    template <typename Context>
    ruvia::task<bool> isUserSuperadmin(Context& c, std::string_view userId) {
        if (userId.empty()) {
            co_return false;
        }
        auto query = db(c).template repository<service::role::entities::RoleEntity>().query_builder("r");
        query.template join<entities::UserRoleEntity>(
                 ruvia::db_join_type::inner,
                 "ur",
                 entities::UserRoleEntity::column<"role_id">().with_alias("ur").to_expr() ==
                     service::role::entities::RoleEntity::column<"id">().with_alias("r").to_expr()
        )
            .where(entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr() == userId)
            .and_where(service::role::entities::RoleEntity::column<"status">().with_alias("r") == "enabled")
            .and_where(service::role::entities::RoleEntity::column<"deleted_at">().with_alias("r").is_null())
            .and_where(service::role::entities::RoleEntity::column<"code">().with_alias("r") == service::role::kSuperAdminRoleCode);
        co_return co_await query.get_exists();
    }

    template <typename Context>
    ruvia::task<std::set<std::string, std::less<>>> loadUserPermissions(Context& c, std::string_view userId) {
        constexpr char kPermissionColumn[] = "permission";
        const std::array<ruvia::pg_source_column, 1> sourceColumns{ { { .name_ = kPermissionColumn } } };
        auto query = db(c).template repository<service::role::entities::RoleEntity>().query_builder("r");
        ruvia::pg_query_builder(query.select({ { kPermissionColumn, ruvia::db_expr::table_column("p", kPermissionColumn) } })
                                    .distinct()
                                    .template join<entities::UserRoleEntity>(
                                        ruvia::db_join_type::inner,
                                        "ur",
                                        entities::UserRoleEntity::column<"role_id">().with_alias("ur").to_expr() ==
                                            service::role::entities::RoleEntity::column<"id">().with_alias("r").to_expr()
                                    ))
            .join_function(
                ruvia::pg_join_type::cross,
                ruvia::db_expr::call("jsonb_array_elements_text", { service::role::entities::RoleEntity::column<"permissions">().with_alias("r").to_expr() }),
                "p",
                {},
                { .lateral_ = true, .columns_ = sourceColumns }
            )
            .builder()
            .where(entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr() == userId)
            .and_where(service::role::entities::RoleEntity::column<"status">().with_alias("r") == "enabled")
            .and_where(service::role::entities::RoleEntity::column<"deleted_at">().with_alias("r").is_null());
        const auto rows = co_await query.template get_many<service::role::entities::RolePermission>();
        std::set<std::string, std::less<>> permissions;
        for (const auto& row : rows) {
            permissions.emplace(row.template get<"permission">());
        }
        co_return permissions;
    }

    template <typename Context>
    ruvia::task<void> ensureTargetManageable(Context& c, std::string_view operatorId, std::string_view targetUserId, std::string_view targetUsername) {
        if (co_await isUserSuperadmin(c, operatorId)) {
            co_return;
        }
        if (targetUsername == "admin" || co_await isUserSuperadmin(c, targetUserId)) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权操作超级管理员账号", 403);
        }
        const auto operatorPermissions = co_await loadUserPermissions(c, operatorId);
        const auto targetPermissions = co_await loadUserPermissions(c, targetUserId);
        for (const auto& permission : targetPermissions) {
            if (permission == "*" || !operatorPermissions.contains(permission)) {
                service::common::fail(service::common::kPermissionDeniedErrorCode, "无权操作权限范围高于自身的用户", 403);
            }
        }
    }

    template <typename Context>
    ruvia::task<void> validateRoles(Context& c, const ruvia::array<ruvia::string>& roleIds, std::string_view operatorId) {
        const bool operatorIsSuperadmin = co_await isUserSuperadmin(c, operatorId);
        std::optional<std::set<std::string, std::less<>>> operatorPermissions;
        std::set<std::string_view, std::less<>> seenRoleIds;
        for (const auto& roleId : roleIds) {
            const auto roleIdView = roleId.view();
            if (!ruvia::uuid::try_parse(roleIdView)) {
                service::common::fail(12005, "角色 ID 必须是 UUID", 400);
            }
            if (!seenRoleIds.emplace(roleIdView).second) {
                service::common::fail(12005, "角色不能重复", 400);
            }
            ruvia::db_find_options options;
            options.where_ = sql::activeId<service::role::entities::RoleEntity>(roleIdView) &&
                service::role::entities::RoleEntity::column<"status">() == "enabled";
            const auto role = co_await db(c).template repository<service::role::entities::RoleEntity>().find_first(options);
            if (!role) {
                service::common::fail(12005, "包含无效角色", 400);
            }
            if (!operatorIsSuperadmin) {
                if (role->template get<"code">() == service::role::kSuperAdminRoleCode) {
                    service::common::fail(service::common::kPermissionDeniedErrorCode, "无权分配超级管理员角色", 403);
                }
                if (!operatorPermissions) {
                    operatorPermissions = co_await loadUserPermissions(c, operatorId);
                }
                constexpr char kPermissionColumn[] = "permission";
                const std::array<ruvia::pg_source_column, 1> sourceColumns{ { { .name_ = kPermissionColumn } } };
                auto permQuery = db(c).template repository<service::role::entities::RoleEntity>().query_builder("r");
                ruvia::pg_query_builder(permQuery.select({ { kPermissionColumn, ruvia::db_expr::table_column("p", kPermissionColumn) } }))
                    .join_function(
                        ruvia::pg_join_type::cross,
                        ruvia::db_expr::call("jsonb_array_elements_text", { service::role::entities::RoleEntity::column<"permissions">().with_alias("r").to_expr() }),
                        "p",
                        {},
                        { .lateral_ = true, .columns_ = sourceColumns }
                    )
                    .builder()
                    .where(service::role::entities::RoleEntity::column<"id">().with_alias("r") == roleIdView);
                const auto rolePerms = co_await permQuery.template get_many<service::role::entities::RolePermission>();
                for (const auto& perm : rolePerms) {
                    const auto code = perm.template get<"permission">();
                    if (code == "*" || !operatorPermissions->contains(code)) {
                        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权分配超出自身权限范围的角色", 403);
                    }
                }
            }
        }
    }

    template <typename Context>
    ruvia::task<void> validateDepartment(Context& c, const std::optional<ruvia::string>& departmentId) {
        if (!departmentId || departmentId->view().empty()) {
            co_return;
        }
        ruvia::db_find_options options;
        options.where_ = sql::activeId<service::dept::entities::DeptEntity>(departmentId->view()) &&
            service::dept::entities::DeptEntity::column<"status">() == "enabled";
        if (!co_await db(c).template repository<service::dept::entities::DeptEntity>().exists(options)) {
            service::common::fail(12006, "部门不存在或已禁用", 400);
        }
    }

    template <typename Context>
    ruvia::task<bool> containsSuperadmin(Context& c, const ruvia::array<ruvia::string>& roleIds) {
        for (const auto& roleId : roleIds) {
            ruvia::db_find_options options;
            options.where_ =
                sql::activeId<service::role::entities::RoleEntity>(roleId.view()) &&
                service::role::entities::RoleEntity::column<"code">() == service::role::kSuperAdminRoleCode;
            if (co_await db(c).template repository<service::role::entities::RoleEntity>().exists(options)) {
                co_return true;
            }
        }
        co_return false;
    }

    static ruvia::task<void> revokeUserSessions(ruvia::db_transaction& tx, std::string_view userId) {
        using Session = service::auth::entities::AuthSessionEntity;
        const ruvia::db_assignment changes[]{
            { Session::column_name<"revoked_at">(), ruvia::db_expr::now() },
            { Session::column_name<"updated_at">(), ruvia::db_expr::now() },
        };
        (void)co_await tx.repository<Session>().update(
            Session::column<"user_id">() == userId && Session::column<"revoked_at">().is_null(),
            changes
        );
    }

    static ruvia::task<void> replaceRoles(ruvia::db_transaction& tx, std::string_view userId, const ruvia::array<ruvia::string>& roleIds, service::common::UuidV7State& uuidState) {
        (void)co_await tx.template repository<entities::UserRoleEntity>().delete_by(
            entities::UserRoleEntity::column<"user_id">() == userId
        );
        for (const auto& roleId : roleIds) {
            entities::UserRoleEntity binding;
            binding.set<"id">(service::utils::nextUuid(uuidState));
            binding.set<"user_id">(userId);
            binding.set<"role_id">(roleId.view());
            (void)co_await tx.template repository<entities::UserRoleEntity>().upsert(binding, { .do_nothing_ = true });
        }
    }
};

} // namespace service::user
