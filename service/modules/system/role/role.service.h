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
#include <ruvia/db_query.h>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/message_live.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/modules/system/auth/auth.entity.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/role/role.error.h"
#include "service/modules/system/role/role.types.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/log.h"
#include "service/utils/uuid.h"

namespace service::role {

namespace sql = service::common::database;

class RoleService {
  public:
    static RoleService& instance() {
        thread_local RoleService service;
        return service;
    }

    template <typename Context>
    ruvia::task<RolePageDataDto> list(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string_view> keyword, std::optional<std::string_view> status) {
        page = (std::max)(std::int64_t{ 1 }, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
        if (page - 1 > (std::numeric_limits<std::int64_t>::max)() / pageSize) {
            service::common::fail(service::common::kBadRequestErrorCode, "分页超出允许范围", 400);
        }
        auto where = entities::RoleEntity::column<"deleted_at">().is_null();
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + std::string(*keyword) + "%";
            where = std::move(where) && (entities::RoleEntity::column<"name">().ilike(pattern) || entities::RoleEntity::column<"code">().ilike(pattern));
        }
        if (status && (*status == "enabled" || *status == "disabled")) {
            where = std::move(where) && entities::RoleEntity::column<"status">() == *status;
        }
        ruvia::db_find_options countOptions;
        countOptions.where_ = std::move(where);
        const auto total = static_cast<std::int64_t>(
            co_await db(c).template repository<entities::RoleEntity>().count(countOptions)
        );
        auto query = roleSelect(c);
        query.where(countOptions.where_)
            .order_by(ruvia::db_expr::column(entities::RoleEntity::column_name<"id">()), ruvia::order_direction::desc)
            .limit(pageSize)
            .offset((page - 1) * pageSize);
        const auto rows = co_await query.get_many();

        ruvia::boxed_array<RoleItemDto> roles;
        for (const auto& row : rows) {
            auto& role = roles.emplace_back();
            fillBase(role, row);
            role.set<"permissions">(co_await loadPermissions(c, role.get<"id">()->view()));
        }
        RolePageDataDto result;
        result.set<"list">(std::move(roles))
            .template set<"total">(total)
            .template set<"page">(page)
            .template set<"pageSize">(pageSize)
            .template set<"totalPages">(total == 0 ? 0 : (total + pageSize - 1) / pageSize);
        co_return result;
    }

    template <typename Context>
    ruvia::task<ruvia::boxed_array<RoleOptionDto>> options(Context& c) {
        ruvia::db_find_options options;

        options.where_ = entities::RoleEntity::column<"status">() == "enabled" &&
            entities::RoleEntity::column<"deleted_at">().is_null();

        const std::array<ruvia::db_order_term, 1> findOrder1{ { { entities::RoleEntity::column<"id">() } } };
        options.order_ = findOrder1;
        const auto rows = co_await db(c).template repository<entities::RoleEntity>().find(options);
        ruvia::boxed_array<RoleOptionDto> result;
        for (const auto& row : rows) {
            auto& item = result.emplace_back();
            item.set<"id">(row.template get<"id">())
                .template set<"name">(row.template get<"name">())
                .template set<"code">(row.template get<"code">());
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> create(Context& c, const CreateRoleBody& body, std::string_view operatorId) {
        const auto code = body.get<"code">().view();
        if (code == kSuperAdminRoleCode) {
            service::common::fail(13003, "不能创建内置超级管理员角色", 400);
        }
        co_await ensureCodeAvailable(c, code, std::nullopt);
        co_await ensurePermissionsGrantable(c, operatorId, body.get<"permissions">());
        const auto name = body.get<"name">().view();
        const auto description =
            body.get<"description">() ? body.get<"description">()->view() : std::string_view{};
        const auto status =
            body.get<"status">() ? body.get<"status">()->view() : std::string_view{ "enabled" };
        const std::string permissions = permissionsJson(body.get<"permissions">());
        const auto id = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        entities::RoleEntity role;
        role.set<"id">(id);
        role.set<"name">(name);
        role.set<"code">(code);
        role.set<"status">(status);
        role.set<"permissions">(permissions);
        if (description.empty()) {
            role.set_null<"description">();
        } else {
            role.set<"description">(description);
        }
        (void)co_await db(c).template repository<entities::RoleEntity>().insert(role);
    }

    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const UpdateRoleBody& body, std::string_view operatorId) {
        ruvia::db_find_options existingOptions;

        existingOptions.where_ = sql::activeId<entities::RoleEntity>(id);
        const auto existing = co_await db(c).template repository<entities::RoleEntity>().find_first(existingOptions);
        if (!existing) {
            service::common::fail(13001, "角色不存在", 404);
        }
        if (existing->template get<"code">() == service::role::kSuperAdminRoleCode) {
            service::common::fail(13003, "内置超级管理员角色不能修改", 400);
        }
        if (body.get<"code">() && body.get<"code">()->view() == service::role::kSuperAdminRoleCode) {
            service::common::fail(13003, "不能修改为内置超级管理员角色编码", 400);
        }
        auto currentPermissions = co_await loadPermissions(c, id);
        co_await ensurePermissionsGrantable(c, operatorId, std::optional<ruvia::array<ruvia::string>>(std::move(currentPermissions)));
        if (body.get<"permissions">()) {
            co_await ensurePermissionsGrantable(c, operatorId, body.get<"permissions">());
        }
        if (body.get<"code">()) {
            co_await ensureCodeAvailable(c, body.get<"code">()->view(), id);
        }

        std::vector<ruvia::db_assignment> changes;
        bool changed = false;
        auto append = [&](std::string_view column, std::string_view value) {
            changes.push_back({ column, ruvia::db_expr::value(value) });
            changed = true;
        };
        if (body.get<"name">()) {
            append(entities::RoleEntity::column_name<"name">(), body.get<"name">()->view());
        }
        if (body.get<"code">()) {
            append(entities::RoleEntity::column_name<"code">(), body.get<"code">()->view());
        }
        if (body.is_present<"description">()) {
            if (body.is_null<"description">() || !body.get<"description">() || body.get<"description">()->view().empty()) {
                changes.push_back({ entities::RoleEntity::column_name<"description">(), ruvia::db_expr::null() });
                changed = true;
            } else {
                append(entities::RoleEntity::column_name<"description">(), body.get<"description">()->view());
            }
        }
        if (body.get<"status">()) {
            append(entities::RoleEntity::column_name<"status">(), body.get<"status">()->view());
        }
        if (body.get<"permissions">()) {
            changes.push_back({ entities::RoleEntity::column_name<"permissions">(), ruvia::db_expr::value(permissionsJson(body.get<"permissions">())).cast(ruvia::db_data_type::jsonb) });
            changed = true;
        }
        if (!changed) {
            co_return;
        }
        const bool securityRelevantChange = body.get<"status">().has_value() || body.get<"permissions">().has_value();
        auto tx = co_await db(c).begin_transaction();
        changes.push_back({ entities::RoleEntity::column_name<"updated_at">(), ruvia::db_expr::now() });
        (void)co_await tx.template repository<entities::RoleEntity>().update(entities::RoleEntity::column<"id">() == id, changes);
        if (securityRelevantChange) {
            ruvia::db_query roleUsers;
            roleUsers.select({ service::user::entities::UserRoleEntity::column<"user_id">().to_expr() })
                .from(service::user::entities::UserRoleEntity::table_name())
                .where(service::user::entities::UserRoleEntity::column<"role_id">() == id);
            const auto userIdsExpr = ruvia::db_expr::subquery(roleUsers);
            auto bumpUsers = tx.template repository<service::user::entities::UserEntity>().update_builder();
            bumpUsers
                .set({
                    service::user::entities::UserEntity::column_name<"token_version">(),
                    ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"token_version">()), ruvia::db_binary_operator::add, ruvia::db_expr::value(std::int64_t{ 1 })),
                })
                .set({ service::user::entities::UserEntity::column_name<"updated_at">(), ruvia::db_expr::now() })
                .where(ruvia::db_expr::binary(ruvia::db_expr::column(service::user::entities::UserEntity::column_name<"id">()), ruvia::db_binary_operator::in, userIdsExpr).is_true());
            (void)co_await bumpUsers.execute();

            auto revokeSessions = tx.template repository<service::auth::entities::AuthSessionEntity>().update_builder();
            revokeSessions
                .set({ service::auth::entities::AuthSessionEntity::column_name<"revoked_at">(), ruvia::db_expr::now() })
                .set({ service::auth::entities::AuthSessionEntity::column_name<"updated_at">(), ruvia::db_expr::now() })
                .where(ruvia::db_expr::binary(ruvia::db_expr::column(service::auth::entities::AuthSessionEntity::column_name<"user_id">()), ruvia::db_binary_operator::in, userIdsExpr).is_true())
                .and_where(ruvia::db_expr::column(service::auth::entities::AuthSessionEntity::column_name<"revoked_at">()).is_null());
            (void)co_await revokeSessions.execute();
        }
        co_await tx.commit();
        if (securityRelevantChange) {
            co_await publishRoleRevocation(c, id);
        }
    }

    template <typename Context>
    ruvia::task<void> remove(Context& c, std::string_view id, std::string_view operatorId) {
        ruvia::db_find_options options;

        options.where_ = sql::activeId<entities::RoleEntity>(id);
        const auto role = co_await db(c).template repository<entities::RoleEntity>().find_first(options);
        if (!role) {
            service::common::fail(13001, "角色不存在", 404);
        }
        if (role->template get<"code">() == service::role::kSuperAdminRoleCode) {
            service::common::fail(13003, "内置超级管理员角色不能删除", 400);
        }
        auto currentPermissions = co_await loadPermissions(c, id);
        co_await ensurePermissionsGrantable(c, operatorId, std::optional<ruvia::array<ruvia::string>>(std::move(currentPermissions)));
        auto assigned = db(c).template repository<service::user::entities::UserRoleEntity>().query_builder("ur");
        assigned.template join<service::user::entities::UserEntity>(ruvia::db_join_type::inner, "u", service::user::entities::UserEntity::column<"id">().with_alias("u").to_expr() == service::user::entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr())
            .where(service::user::entities::UserRoleEntity::column<"role_id">() == id)
            .and_where(service::user::entities::UserEntity::column<"deleted_at">().with_alias("u").to_expr().is_null());
        if (co_await assigned.get_exists()) {
            service::common::fail(13004, "角色仍有用户使用，不能删除", 409);
        }
        const ruvia::db_assignment deletionChanges[]{
            { entities::RoleEntity::column_name<"deleted_at">(), ruvia::db_expr::now() },
            { entities::RoleEntity::column_name<"updated_at">(), ruvia::db_expr::now() }
        };
        (void)co_await db(c).template repository<entities::RoleEntity>().update(
            entities::RoleEntity::column<"id">() == id,
            deletionChanges
        );
    }

  private:
    template <typename Context>
    static ruvia::task<void> publishRoleRevocation(Context& c, std::string_view roleId) {
        try {
            const auto& identity = c.template worker_state<std::optional<service::common::WorkerIdentity>>();
            if (!identity) {
                co_return;
            }
            const auto payload = service::message::live::encodeAuthRevoke("all");
            (void)co_await redis(c).command("PUBLISH", service::message::live::authRevokeChannel(identity->channels), payload);
            (void)co_await redis(c).command("PUBLISH", service::message::live::channel(identity->channels, service::message::live::topic::kAuth), roleId);
        } catch (const std::exception& error) {
            LOG_WARN << "publish role auth revocation failed: " << error.what();
        }
    }

    template <typename Context>
    static ruvia::db_query_builder<entities::RoleEntity> roleSelect(Context& c) {
        auto roles = db(c).template repository<entities::RoleEntity>().query_builder("role");
        roles.select({ { "id" }, { "name" }, { "code" }, { "description", ruvia::db_expr::coalesce({ entities::RoleEntity::column<"description">().with_alias("role").to_expr(), ruvia::db_expr::value("") }) }, { "status" }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::RoleEntity::column<"created_at">().with_alias("role").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::RoleEntity::column<"updated_at">().with_alias("role").to_expr() }) } });
        return roles;
    }

    static void fillBase(RoleItemDto& item, const entities::RoleEntity& row) {
        item.set<"id">(row.template get<"id">());
        item.set<"name">(row.template get<"name">());
        item.set<"code">(row.template get<"code">());
        item.set<"description">(row.template get<"description">());
        item.set<"status">(row.template get<"status">());
        item.set<"createdAt">(row.template get<"created_at">());
        item.set<"updatedAt">(row.template get<"updated_at">());
    }

    template <typename Context>
    ruvia::task<ruvia::array<ruvia::string>> loadPermissions(Context& c, std::string_view id) {
        constexpr char kPermissionColumn[] = "permission";
        auto query = db(c).template repository<entities::RoleEntity>().query_builder("role");
        const std::array<ruvia::db_source_column, 1> sourceColumns2{ { { .name_ = kPermissionColumn } } };
        query.select({ { kPermissionColumn, ruvia::db_expr::column(kPermissionColumn, "values") } })

            .join_function(ruvia::db_join_type::cross, ruvia::db_expr::call("jsonb_array_elements_text", { entities::RoleEntity::column<"permissions">().with_alias("role").to_expr() }), "values", {}, { .lateral_ = true, .columns_ = sourceColumns2 })
            .where(entities::RoleEntity::column<"id">() == id)
            .order_by(ruvia::db_expr::column(kPermissionColumn, "values"));
        const auto rows = co_await query.template get_many<entities::RolePermission>();
        ruvia::array<ruvia::string> result;
        for (const auto& row : rows) {
            result.emplace_back(row.template get<"permission">());
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> ensurePermissionsGrantable(
        Context& c,
        std::string_view operatorId,
        const std::optional<ruvia::array<ruvia::string>>& requested
    ) {
        if (!requested || requested->empty()) {
            co_return;
        }
        if (operatorId.empty()) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
        }
        auto superadminQuery = db(c).template repository<entities::RoleEntity>().query_builder("r");
        superadminQuery.template join<service::user::entities::UserRoleEntity>(
                           ruvia::db_join_type::inner,
                           "ur",
                           service::user::entities::UserRoleEntity::column<"role_id">().with_alias("ur").to_expr() ==
                               entities::RoleEntity::column<"id">().with_alias("r").to_expr()
        )
            .where(service::user::entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr() == operatorId)
            .and_where(entities::RoleEntity::column<"status">().with_alias("r") == "enabled")
            .and_where(entities::RoleEntity::column<"deleted_at">().with_alias("r").is_null())
            .and_where(entities::RoleEntity::column<"code">().with_alias("r") == kSuperAdminRoleCode);
        if (co_await superadminQuery.get_exists()) {
            co_return;
        }

        constexpr char kPermissionColumn[] = "permission";
        const std::array<ruvia::db_source_column, 1> sourceColumns{ { { .name_ = kPermissionColumn } } };
        auto grantedQuery = db(c).template repository<entities::RoleEntity>().query_builder("r");
        grantedQuery.select({ { kPermissionColumn, ruvia::db_expr::column(kPermissionColumn, "p") } })
            .distinct()
            .template join<service::user::entities::UserRoleEntity>(
                ruvia::db_join_type::inner,
                "ur",
                service::user::entities::UserRoleEntity::column<"role_id">().with_alias("ur").to_expr() ==
                    entities::RoleEntity::column<"id">().with_alias("r").to_expr()
            )
            .join_function(
                ruvia::db_join_type::cross,
                ruvia::db_expr::call("jsonb_array_elements_text", { entities::RoleEntity::column<"permissions">().with_alias("r").to_expr() }),
                "p",
                {},
                { .lateral_ = true, .columns_ = sourceColumns }
            )
            .where(service::user::entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr() == operatorId)
            .and_where(entities::RoleEntity::column<"status">().with_alias("r") == "enabled")
            .and_where(entities::RoleEntity::column<"deleted_at">().with_alias("r").is_null());
        const auto rows = co_await grantedQuery.template get_many<entities::RolePermission>();
        std::set<std::string, std::less<>> held;
        for (const auto& row : rows) {
            held.emplace(row.template get<"permission">());
        }
        for (const auto& permission : *requested) {
            const auto value = permission.view();
            if (value == "*" || !held.contains(value)) {
                service::common::fail(service::common::kPermissionDeniedErrorCode, "无权授予通配符或超出自身范围的权限", 403);
            }
        }
    }

    template <typename Context>
    ruvia::task<void> ensureCodeAvailable(Context& c, std::string_view code, std::optional<std::string_view> excludedId) {
        ruvia::db_find_options options;
        options.where_ = entities::RoleEntity::column<"code">() == code;
        if (excludedId) {
            options.where_ = std::move(options.where_) && entities::RoleEntity::column<"id">() != *excludedId;
        }
        if (co_await db(c).template repository<entities::RoleEntity>().exists(options)) {
            service::common::fail(13002, "角色编码已存在", 409);
        }
    }
};

} // namespace service::role
