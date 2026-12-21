#include "service/modules/system/role/role.service.h"

#include <algorithm>
#include <array>
#include <limits>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/model_json.h>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/uuid.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/role/role.error.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/uuid.h"

namespace service::role {

namespace {

namespace sql = service::common::database;

ruvia::db_query_builder<entities::RoleEntity> roleSelect(ruvia::context& c) {
    auto roles = ruvia::db(c).repository<entities::RoleEntity>().query_builder("role");
    roles.select({ { "id" }, { "name" }, { "code" }, entities::RoleEntity::column<"description">("role").coalesce(""), { "status" }, { "permissions", entities::RoleEntity::column<"permissions">("role").to_expr().cast(ruvia::db_data_type::text) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::RoleEntity::column<"created_at">("role").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::RoleEntity::column<"updated_at">("role").to_expr() }) } });
    return roles;
}

ruvia::model_array<ruvia::model_string> parsePermissions(std::string_view json) {
    auto parsed = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(json);
    if (!parsed.has_value()) {
        return {};
    }
    auto items = std::move(parsed).value();
    std::sort(items.begin(), items.end(), [](const ruvia::model_string& lhs, const ruvia::model_string& rhs) {
        return lhs.view() < rhs.view();
    });
    return items;
}

void fillBase(RoleItemDto& item, const entities::RoleEntity& row) {
    item.set<"id">(row.get<"id">());
    item.set<"name">(row.get<"name">());
    item.set<"code">(row.get<"code">());
    item.set<"description">(row.get<"description">());
    item.set<"status">(row.get<"status">());
    item.set<"permissions">(parsePermissions(row.get<"permissions">()));
    item.set<"createdAt">(row.get<"created_at">());
    item.set<"updatedAt">(row.get<"updated_at">());
}

ruvia::task<void> ensurePermissionsGrantable(
    ruvia::context& c,
    std::string_view operatorId,
    const std::optional<ruvia::model_array<ruvia::model_string>>& requested
) {
    if (!requested || requested->empty()) {
        co_return;
    }
    if (operatorId.empty()) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    if (co_await service::auth::AuthService::isSuperAdmin(c, operatorId)) {
        co_return;
    }
    const auto held = co_await service::auth::AuthService::loadUserPermissions(c, operatorId);
    for (const auto& permission : *requested) {
        const auto value = permission.view();
        if (value == "*" || !held.contains(value)) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权授予通配符或超出自身范围的权限", 403);
        }
    }
}

ruvia::task<void> ensureCodeAvailable(
    ruvia::context& c,
    std::string_view code,
    std::optional<std::string_view> excludedId
) {
    ruvia::db_find_options options;
    options.where_ = entities::RoleEntity::column<"code">() == code;
    if (excludedId) {
        options.where_ = std::move(options.where_) && entities::RoleEntity::column<"id">() != *excludedId;
    }
    if (co_await ruvia::db(c).repository<entities::RoleEntity>().exists(options)) {
        service::common::fail(13002, "角色编码已存在", 409);
    }
}

} // namespace

ruvia::task<RolePageDataDto> RoleService::list(
    ruvia::context& c,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> keyword,
    std::optional<std::string_view> status
) {
    const auto paging = service::common::normalizePage(page, pageSize);
    page = paging.page;
    pageSize = paging.pageSize;
    auto where = entities::RoleEntity::column<"deleted_at">().is_null();
    if (keyword && !keyword->empty()) {
        const auto pattern = "%" + std::string(*keyword) + "%";
        where = std::move(where) && (ruvia::pg_column<entities::RoleEntity, "name">().ilike(pattern) || ruvia::pg_column<entities::RoleEntity, "code">().ilike(pattern));
    }
    if (status && (*status == "enabled" || *status == "disabled")) {
        where = std::move(where) && entities::RoleEntity::column<"status">() == *status;
    }
    auto query = roleSelect(c);
    query.where(std::move(where))
        .order_by(ruvia::db_expr::column(entities::RoleEntity::column_name<"id">()), ruvia::order_direction::desc)
        .limit(pageSize)
        .offset(paging.offset);
    const auto [rows, count] = co_await query.get_many_and_count();
    const auto total = static_cast<std::int64_t>(count);

    ruvia::model_boxed_array<RoleItemDto> roles;
    for (const auto& row : rows) {
        auto& role = roles.emplace_back();
        fillBase(role, row);
    }
    RolePageDataDto result;
    result.set<"list">(std::move(roles))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total == 0 ? 0 : 1 + (total - 1) / pageSize);
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<RoleOptionDto>> RoleService::options(ruvia::context& c) {
    ruvia::db_find_options options;

    options.where_ = entities::RoleEntity::column<"status">() == "enabled" &&
        entities::RoleEntity::column<"deleted_at">().is_null();

    const std::array<ruvia::db_order_term, 1> findOrder1{ { { entities::RoleEntity::column<"id">() } } };
    options.order_ = findOrder1;
    const auto rows = co_await ruvia::db(c).repository<entities::RoleEntity>().find(options);
    ruvia::model_boxed_array<RoleOptionDto> result;
    for (const auto& row : rows) {
        auto& item = result.emplace_back();
        item.set<"id">(row.get<"id">())
            .set<"name">(row.get<"name">())
            .set<"code">(row.get<"code">());
    }
    co_return result;
}

ruvia::task<void> RoleService::create(ruvia::context& c, const CreateRoleBody& body, std::string_view operatorId) {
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
    const auto id = service::utils::nextUuid(c.worker_state<service::common::UuidV7State>());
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
    (void)co_await ruvia::db(c).repository<entities::RoleEntity>().insert(role);
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> RoleService::update(ruvia::context& c, std::string_view id, const UpdateRoleBody& body, std::string_view operatorId) {
    ruvia::db_find_options existingOptions;

    existingOptions.where_ = sql::activeId<entities::RoleEntity>(id);
    const auto existing = co_await ruvia::db(c).repository<entities::RoleEntity>().find_first(existingOptions);
    if (!existing) {
        service::common::fail(13001, "角色不存在", 404);
    }
    if (existing->get<"code">() == service::role::kSuperAdminRoleCode) {
        service::common::fail(13003, "内置超级管理员角色不能修改", 400);
    }
    if (body.get<"code">() && body.get<"code">()->view() == service::role::kSuperAdminRoleCode) {
        service::common::fail(13003, "不能修改为内置超级管理员角色编码", 400);
    }
    auto currentPermissions = parsePermissions(existing->get<"permissions">());
    co_await ensurePermissionsGrantable(c, operatorId, std::optional<ruvia::model_array<ruvia::model_string>>(std::move(currentPermissions)));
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
            changes.push_back(entities::RoleEntity::column<"description">().set_null());
            changed = true;
        } else {
            append(entities::RoleEntity::column_name<"description">(), body.get<"description">()->view());
        }
    }
    if (body.get<"status">()) {
        append(entities::RoleEntity::column_name<"status">(), body.get<"status">()->view());
    }
    if (body.get<"permissions">()) {
        changes.push_back(entities::RoleEntity::column<"permissions">().set(ruvia::db_expr::value(permissionsJson(body.get<"permissions">())).cast(ruvia::db_data_type::jsonb)));
        changed = true;
    }
    if (!changed) {
        co_return;
    }
    changes.push_back(entities::RoleEntity::column<"updated_at">().set_now());
    (void)co_await ruvia::db(c).repository<entities::RoleEntity>().update(entities::RoleEntity::column<"id">() == id, changes);
    co_await service::system::OutboxService::notifyCommitted(c);
}

ruvia::task<void> RoleService::remove(ruvia::context& c, std::string_view id, std::string_view operatorId) {
    ruvia::db_find_options options;

    options.where_ = sql::activeId<entities::RoleEntity>(id);
    const auto role = co_await ruvia::db(c).repository<entities::RoleEntity>().find_first(options);
    if (!role) {
        service::common::fail(13001, "角色不存在", 404);
    }
    if (role->get<"code">() == service::role::kSuperAdminRoleCode) {
        service::common::fail(13003, "内置超级管理员角色不能删除", 400);
    }
    auto currentPermissions = parsePermissions(role->get<"permissions">());
    co_await ensurePermissionsGrantable(c, operatorId, std::optional<ruvia::model_array<ruvia::model_string>>(std::move(currentPermissions)));
    auto assigned = ruvia::db(c).repository<service::user::entities::UserRoleEntity>().query_builder("ur");
    assigned.join<service::user::entities::UserEntity>(ruvia::db_join_type::inner, "u", service::user::entities::UserEntity::column<"id">("u") == service::user::entities::UserRoleEntity::column<"user_id">("ur"))
        .where(service::user::entities::UserRoleEntity::column<"role_id">() == id)
        .and_where(service::user::entities::UserEntity::column<"deleted_at">("u").to_expr().is_null());
    if (co_await assigned.get_exists()) {
        service::common::fail(13004, "角色仍有用户使用，不能删除", 409);
    }
    const ruvia::db_assignment deletionChanges[]{
        entities::RoleEntity::column<"deleted_at">().set_now(),
        entities::RoleEntity::column<"updated_at">().set_now()
    };
    (void)co_await ruvia::db(c).repository<entities::RoleEntity>().update(
        entities::RoleEntity::column<"id">() == id,
        deletionChanges
    );
    co_await service::system::OutboxService::notifyCommitted(c);
}

} // namespace service::role
