#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <db_query.h>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/uuid.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/role/role.types.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/uuid.h"

namespace service::role {

namespace db = service::common::database;

class RoleService {
  public:
    static RoleService& instance() {
        thread_local RoleService service;
        return service;
    }

    template <typename Context>
    ruvia::task<RolePageDataDto> list(Context& c, std::int64_t page, std::int64_t pageSize, std::optional<std::string> keyword, std::optional<std::string> status) {
        page = std::max<std::int64_t>(1, page);
        pageSize = std::clamp<std::int64_t>(pageSize, 1, 100);
        auto where = entities::RoleEntity::column<"deleted_at">().is_null();
        if (keyword && !keyword->empty()) {
            const auto pattern = "%" + *keyword + "%";
            where = std::move(where) && (entities::RoleEntity::column<"name">().ilike(pattern) || entities::RoleEntity::column<"code">().ilike(pattern));
        }
        if (status && (*status == "enabled" || *status == "disabled")) {
            where = std::move(where) && entities::RoleEntity::column<"status">() == *status;
        }
        ruvia::db_find_options countOptions;
        countOptions.where_ = std::move(where);
        const auto total = static_cast<std::int64_t>(
            co_await c.db().template repository<entities::RoleEntity>().count(countOptions)
        );
        auto query = roleSelect(c);
        query.where(ruvia::db_predicate(ruvia::db_expr(countOptions.where_).owned()))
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
        const auto rows = co_await c.db().template repository<entities::RoleEntity>().find(options);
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
    ruvia::task<void> create(Context& c, const CreateRoleBody& body) {
        const std::string code(body.get<"code">().view());
        co_await ensureCodeAvailable(c, code, std::nullopt);
        const std::string name(body.get<"name">().view());
        const std::string description =
            body.get<"description">() ? std::string(body.get<"description">()->view()) : "";
        const std::string status =
            body.get<"status">() ? std::string(body.get<"status">()->view()) : "enabled";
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
        (void)co_await c.db().template repository<entities::RoleEntity>().insert(role);
    }

    template <typename Context>
    ruvia::task<void> update(Context& c, std::string_view id, const UpdateRoleBody& body) {
        ruvia::db_find_options existingOptions;

        existingOptions.where_ = db::activeId<entities::RoleEntity>(id);
        const auto existing = co_await c.db().template repository<entities::RoleEntity>().find_one(existingOptions);
        if (!existing) {
            service::common::fail(13001, "角色不存在", 404);
        }
        if (existing->template get<"code">() == service::role::kSuperAdminRoleCode) {
            service::common::fail(13003, "内置超级管理员角色不能修改", 400);
        }
        if (body.get<"code">()) {
            co_await ensureCodeAvailable(c, std::string(body.get<"code">()->view()), std::string(id));
        }

        ruvia::db_query query;
        std::vector<ruvia::db_assignment> changes;
        bool changed = false;
        auto append = [&](std::string_view column, std::string_view value) {
            changes.push_back({ column, ruvia::db_expr::value(value).expression(query) });
            changed = true;
        };
        if (body.get<"name">()) {
            append(entities::RoleEntity::column_name<"name">(), body.get<"name">()->view());
        }
        if (body.get<"code">()) {
            append(entities::RoleEntity::column_name<"code">(), body.get<"code">()->view());
        }
        if (body.get<"description">()) {
            append(entities::RoleEntity::column_name<"description">(), body.get<"description">()->view());
        }
        if (body.get<"status">()) {
            append(entities::RoleEntity::column_name<"status">(), body.get<"status">()->view());
        }
        if (body.get<"permissions">()) {
            changes.push_back({ entities::RoleEntity::column_name<"permissions">(), ruvia::db_expr(ruvia::db_expr::value(permissionsJson(body.get<"permissions">())).expression(query)).cast(ruvia::db_data_type::jsonb).expression(query) });
            changed = true;
        }
        if (!changed) {
            co_return;
        }
        changes.push_back({ entities::RoleEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(query) });
        (void)co_await c.db().template repository<entities::RoleEntity>().update(entities::RoleEntity::column<"id">() == id, changes);
    }

    template <typename Context>
    ruvia::task<void> remove(Context& c, std::string_view id) {
        ruvia::db_find_options options;

        options.where_ = db::activeId<entities::RoleEntity>(id);
        const auto role = co_await c.db().template repository<entities::RoleEntity>().find_one(options);
        if (!role) {
            service::common::fail(13001, "角色不存在", 404);
        }
        if (role->template get<"code">() == service::role::kSuperAdminRoleCode) {
            service::common::fail(13003, "内置超级管理员角色不能删除", 400);
        }
        ruvia::db_query expressions;
        auto assigned = c.db().template repository<service::user::entities::UserRoleEntity>().query_builder("ur");
        assigned.template join<service::user::entities::UserEntity>(ruvia::db_join_type::inner, "u", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(service::user::entities::UserEntity::column<"id">().with_alias("u").to_expr(), ruvia::db_binary_operator::equal, service::user::entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr()).expression(expressions)).owned()))
            .where(ruvia::db_predicate(ruvia::db_expr(service::user::entities::UserRoleEntity::column<"role_id">() == id).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, service::user::entities::UserEntity::column<"deleted_at">().with_alias("u").to_expr()).expression(expressions)).owned()));
        if (co_await assigned.get_exists()) {
            service::common::fail(13004, "角色仍有用户使用，不能删除", 409);
        }
        const ruvia::db_assignment deletionChanges[]{
            { entities::RoleEntity::column_name<"deleted_at">(), ruvia::db_expr::call("now").expression(expressions) },
            { entities::RoleEntity::column_name<"updated_at">(), ruvia::db_expr::call("now").expression(expressions) }
        };
        (void)co_await c.db().template repository<entities::RoleEntity>().update(
            entities::RoleEntity::column<"id">() == id,
            deletionChanges
        );
    }

  private:
    template <typename Context>
    static ruvia::db_query_builder<entities::RoleEntity, ruvia::db_executor> roleSelect(Context& c) {
        ruvia::db_query expressions;
        auto roles = c.db().template repository<entities::RoleEntity>().query_builder("role");
        roles.select({ { "id" }, { "name" }, { "code" }, { "description", ruvia::db_expr::coalesce({ entities::RoleEntity::column<"description">().with_alias("role").to_expr(), ruvia::db_expr::value("").expression(expressions) }).expression(expressions) }, { "status" }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::RoleEntity::column<"created_at">().with_alias("role").to_expr() }).expression(expressions) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::RoleEntity::column<"updated_at">().with_alias("role").to_expr() }).expression(expressions) } });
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
        ruvia::db_query expressions;
        constexpr char kPermissionColumn[] = "permission";
        auto query = c.db().template repository<entities::RoleEntity>().query_builder("role");
        const std::array<ruvia::db_source_column, 1> sourceColumns2{ { { .name_ = kPermissionColumn } } };
        query.select({ { kPermissionColumn, ruvia::db_expr::column(kPermissionColumn, "values").expression(expressions) } })

            .join_function(ruvia::db_join_type::cross, ruvia::db_expr::call("jsonb_array_elements_text", { entities::RoleEntity::column<"permissions">().with_alias("role").to_expr() }).expression(expressions), "values", {}, { .lateral_ = true, .columns_ = sourceColumns2 })
            .where(ruvia::db_predicate(ruvia::db_expr(entities::RoleEntity::column<"id">() == id).owned()))
            .order_by(ruvia::db_expr::column(kPermissionColumn, "values").expression(expressions));
        const auto rows = co_await query.template get_many<entities::RolePermission>();
        ruvia::array<ruvia::string> result;
        for (const auto& row : rows) {
            result.emplace_back(row.template get<"permission">());
        }
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> ensureCodeAvailable(Context& c, const std::string& code, std::optional<std::string> excludedId) {
        ruvia::db_find_options options;
        options.where_ = entities::RoleEntity::column<"code">() == code;
        if (excludedId) {
            options.where_ = std::move(options.where_) && entities::RoleEntity::column<"id">() != *excludedId;
        }
        if (co_await c.db().template repository<entities::RoleEntity>().exists(options)) {
            service::common::fail(13002, "角色编码已存在", 409);
        }
    }
};

} // namespace service::role
