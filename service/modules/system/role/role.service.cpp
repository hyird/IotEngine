#include "service/modules/system/role/role.service.h"

#include <algorithm>
#include <array>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_query.h>
#include <ruvia/entity_interop.h>
#include <ruvia/model_json.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/dept/dept.service.h"
#include "service/modules/system/identity/identity.service.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/role/role.error.h"

namespace service::role {

namespace {

namespace sql = service::common::database;

ruvia::db_query_builder<entities::RoleEntity> roleSelect(ruvia::context& c) {
    auto roles = ruvia::db(c).repository<entities::RoleEntity>().query_builder("role");
    roles.select({ { "id" }, { "name" }, { "code" }, entities::RoleEntity::column<"description">("role").coalesce(""), { "status" }, { "permissions", entities::RoleEntity::column<"permissions">("role").to_expr().cast(ruvia::db_data_type::text) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::RoleEntity::column<"created_at">("role").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { entities::RoleEntity::column<"updated_at">("role").to_expr() }) } });
    return roles;
}

using Role = entities::RoleEntity;
using Dept = dept::DeptService;

void collectAuthority(Authority& result, std::string_view code, std::string_view permissions) {
    result.superadmin |= code == kSuperAdminRoleCode;
    for (const auto& entry : parsePermissions(permissions)) {
        result.permissions.emplace(entry.view());
    }
}

template <typename Database>
ruvia::task<Authority> loadAuthority(Database database, std::string_view userId, RoleService::Scope scope, ruvia::model_array<identity::RoleOptionDto>* roles) {
    using Scope = RoleService::Scope;
    auto query = database.template repository<Role>().query_builder("member");
    const auto departmentId = ruvia::db_expr::table_column("member", "department_id");
    const bool withDepartment = scope == Scope::Device || scope == Scope::Resource;
    const auto memberId = ruvia::db_expr::table_column("member", "user_id");
    query.with("member", identity::membershipsQuery(scope != Scope::ManagementTarget)).from_cte("member").template join<Role>(ruvia::db_join_type::left, "r", Role::column<"id">("r").to_expr() == ruvia::db_expr::table_column("member", "role_id") && Role::column<"status">("r") == "enabled" && Role::column<"deleted_at">("r").is_null()).where(memberId == sql::uuid(userId));
    if (withDepartment) {
        query.left_join(Dept::directoryQuery(scope == Scope::Device ? Dept::Directory::Enabled : Dept::Directory::Existing), "d", ruvia::db_expr::table_column("d", "id") == departmentId);
    }
    query.select({ Role::column<"code">("r").coalesce_text(), Role::column<"permissions">("r").coalesce_text(), { "department_id", scope == Scope::Device ? sql::emptyText("id", "d") : sql::emptyText("department_id", "member") }, { "department_path", withDepartment ? sql::emptyText("materialized_path", "d") : sql::text("") }, { "id", roles ? sql::emptyText("id", "r") : sql::text("") }, { "name", roles ? sql::emptyText("name", "r") : sql::text("") } });
    if (roles) {
        query.order_by(Role::column<"id">("r").asc());
    }
    const auto rows = co_await query.template get_many<entities::GrantedRole>();
    if (rows.empty()) {
        if (scope == Scope::Device) {
            service::common::fail(service::common::kTokenInvalidErrorCode, "用户状态无效", 401);
        }
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    Authority result;
    result.departmentId = rows[0].template get<"department_id">();
    result.departmentPath = rows[0].template get<"department_path">();
    for (const auto& row : rows) {
        const auto& code = row.template get<"code">();
        if (code.empty()) {
            continue;
        }
        collectAuthority(result, code, row.template get<"permissions">());
        if (roles) {
            roles->emplace_back(ruvia::from_entity<identity::RoleOptionDto>(row));
        }
    }
    co_return result;
}

void ensurePermissionsGrantable(const Authority& held, const ruvia::model_array<ruvia::model_string>& requested) {
    if (held.superadmin) {
        return;
    }
    for (const auto& permission : requested) {
        const auto value = permission.view();
        if (value == "*" || !held.permissions.contains(value)) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权授予通配符或超出自身范围的权限", 403);
        }
    }
}

// 与 vpn_desktop_user_authorized 的三项授权保持一致。角色显示信息不影响路由。
auto vpnPermissions(const ruvia::model_array<ruvia::model_string>& permissions) {
    std::array<bool, 3> result{};
    for (const auto& entry : permissions) {
        const auto code = entry.view();
        if (code == "*") {
            result.fill(true);
            break;
        }
        result[0] |= code == "iot:vpn:query";
        result[1] |= code == "iot:vpn:enroll";
        result[2] |= code == "iot:edge:query";
    }
    return result;
}

ruvia::task<bool> verifyRoleChange(ruvia::db_transaction& tx, std::string_view id, std::string_view operatorId, const UpdateRoleBody* body) {
    auto query = tx.repository<Role>().query_builder();
    query.select({ { "code" }, { "permissions" }, { "status" } })
        .where(sql::activeId<Role>(id))
        .lock({ .mode_ = ruvia::db_row_lock::update });
    const auto role = co_await query.get_first();
    if (!role) {
        service::common::fail(13001, "角色不存在", 404);
    }
    if (role->get<"code">() == kSuperAdminRoleCode) {
        service::common::fail(13003, body ? "内置超级管理员角色不能修改" : "内置超级管理员角色不能删除", 400);
    }
    const auto held = co_await RoleService::authority(tx, operatorId);
    const auto current = parsePermissions(role->get<"permissions">());
    ensurePermissionsGrantable(held, current);
    if (!body) {
        co_return false;
    }
    const auto& permissions = body->get<"permissionCodes">();
    if (permissions) {
        ensurePermissionsGrantable(held, *permissions);
    }
    const auto before = role->get<"status">() == "enabled" ? vpnPermissions(current) : std::array<bool, 3>{};
    const auto& status = body->get<"status">();
    const bool enabled = status ? status->view() == "enabled" : role->get<"status">() == "enabled";
    co_return before != (enabled ? vpnPermissions(permissions ? *permissions : current) : std::array<bool, 3>{});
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

ruvia::task<Authority> RoleService::authority(ruvia::db_executor database, std::string_view userId, Scope scope, ruvia::model_array<identity::RoleOptionDto>* roles) {
    return loadAuthority<ruvia::db_executor>(std::move(database), userId, scope, roles);
}

ruvia::task<Authority> RoleService::authority(ruvia::db_transaction& tx, std::string_view userId, Scope scope, ruvia::model_array<identity::RoleOptionDto>* roles) {
    return loadAuthority<ruvia::db_transaction&>(tx, userId, scope, roles);
}

ruvia::task<Authority> RoleService::assignedAuthority(ruvia::db_transaction& tx, const ruvia::model_array<ruvia::model_string>& roleIds) {
    Authority result;
    if (roleIds.empty()) {
        co_return result;
    }
    std::set<std::string_view, std::less<>> seenRoleIds;
    std::vector<ruvia::db_expr> roleIdExprs;
    roleIdExprs.reserve(roleIds.size());
    for (const auto& roleId : roleIds) {
        const auto roleIdView = roleId.view();
        if (!ruvia::uuid::try_parse(roleIdView)) {
            service::common::fail(12005, "角色 ID 必须是 UUID", 400);
        }
        if (!seenRoleIds.emplace(roleIdView).second) {
            service::common::fail(12005, "角色不能重复", 400);
        }
        roleIdExprs.push_back(sql::uuid(roleIdView));
    }

    auto roleQuery = tx.repository<Role>().query_builder("r");
    roleQuery.where(ruvia::db_expr::binary(Role::column<"id">("r").to_expr(), ruvia::db_binary_operator::in, ruvia::db_expr::list(std::move(roleIdExprs))).is_true())
        .and_where(Role::column<"status">("r") == "enabled")
        .and_where(Role::column<"deleted_at">("r").is_null());
    roleQuery.select({ { "code" }, { "permissions" } }).order_by(Role::column<"id">("r").asc()).lock({ .mode_ = ruvia::db_row_lock::share });
    const auto roles = co_await roleQuery.get_many();
    if (roles.size() != seenRoleIds.size()) {
        service::common::fail(12005, "包含无效角色", 400);
    }
    for (const auto& role : roles) {
        collectAuthority(result, role.get<"code">(), role.get<"permissions">());
    }
    co_return result;
}

ruvia::task<void> RoleService::fillAssignments(ruvia::db_executor database, ruvia::model_boxed_array<identity::UserItemDto>& users) {
    if (users.empty()) {
        co_return;
    }
    std::unordered_map<std::string_view, identity::UserItemDto*> byId;
    std::vector<ruvia::db_expr> userIds;
    userIds.reserve(users.size());
    for (auto& user : users) {
        const auto id = user.get<"id">()->view();
        userIds.push_back(sql::uuid(id));
        byId.emplace(id, &user);
        (void)user.ensure<"roles">();
    }
    auto query = database.repository<Role>().query_builder("r");
    const auto userId = ruvia::db_expr::table_column("m", "user_id");
    query.select({ { "user_id", sql::text(userId) }, { "id", sql::text(Role::column<"id">("r").to_expr()) }, Role::column<"name">("r").select(), Role::column<"code">("r").select() })
        .inner_join(identity::membershipsQuery(false), "m", ruvia::db_expr::table_column("m", "role_id") == Role::column<"id">("r").to_expr())
        .where(ruvia::db_expr::binary(userId, ruvia::db_binary_operator::in, ruvia::db_expr::list(std::move(userIds))).is_true())
        .and_where(Role::column<"deleted_at">("r").is_null())
        .order_by(userId)
        .add_order_by(Role::column<"id">("r").asc());
    const auto rows = co_await query.get_many<entities::UserRoleRow>();
    for (const auto& row : rows) {
        byId.at(row.get<"user_id">())->ensure<"roles">().emplace_back(ruvia::from_entity<identity::RoleOptionDto>(row));
    }
}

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
    roles.reserve(rows.size());
    for (const auto& row : rows) {
        auto& role = roles.emplace_back(ruvia::from_entity<RoleItemDto>(row));
        auto permissions = parsePermissions(row.get<"permissions">());
        std::sort(permissions.begin(), permissions.end(), [](const auto& lhs, const auto& rhs) {
            return lhs.view() < rhs.view();
        });
        role.set<"permissionCodes">(std::move(permissions));
    }
    RolePageDataDto result;
    result.set<"list">(std::move(roles))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total == 0 ? 0 : 1 + (total - 1) / pageSize);
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<identity::RoleOptionDto>> RoleService::options(ruvia::context& c) {
    auto query = ruvia::db(c).repository<Role>().query_builder();
    query.select({ { "id" }, { "name" }, { "code" } })
        .where(Role::column<"status">() == "enabled" && Role::column<"deleted_at">().is_null())
        .order_by(Role::column<"id">().asc());
    const auto rows = co_await query.get_many();
    ruvia::model_boxed_array<identity::RoleOptionDto> result;
    result.reserve(rows.size());
    for (const auto& row : rows) {
        result.emplace_back(ruvia::from_entity<identity::RoleOptionDto>(row));
    }
    co_return result;
}

ruvia::task<void> RoleService::create(ruvia::context& c, const CreateRoleBody& body, std::string_view operatorId) {
    const auto code = body.get<"code">().view();
    if (code == kSuperAdminRoleCode) {
        service::common::fail(13003, "不能创建内置超级管理员角色", 400);
    }
    co_await ensureCodeAvailable(c, code, std::nullopt);
    const auto& permissions = body.get<"permissionCodes">();
    if (permissions) {
        ensurePermissionsGrantable(co_await authority(ruvia::db(c), operatorId), *permissions);
    }
    entities::RoleEntity role;
    ruvia::apply_model_patch(role, body);
    role.set<"permissions">(permissionsJson(permissions));
    role.set<"id">(service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    if (body.get<"description">() && body.get<"description">()->empty()) {
        role.set_null<"description">();
    }
    (void)co_await ruvia::db(c).repository<entities::RoleEntity>().insert(role);
    common::changed(c, message::live::topic::kAuth);
}

ruvia::task<void> RoleService::update(ruvia::context& c, std::string_view id, const UpdateRoleBody& body, std::string_view operatorId) {
    if (body.get<"code">() && body.get<"code">()->view() == service::role::kSuperAdminRoleCode) {
        service::common::fail(13003, "不能修改为内置超级管理员角色编码", 400);
    }
    if (body.get<"code">()) {
        co_await ensureCodeAvailable(c, body.get<"code">()->view(), id);
    }

    std::vector<ruvia::db_assignment> changes;
    if (body.get<"name">()) {
        changes.push_back(Role::column<"name">().set(body.get<"name">()->view()));
    }
    if (body.get<"code">()) {
        changes.push_back(Role::column<"code">().set(body.get<"code">()->view()));
    }
    if (body.is_present<"description">()) {
        const auto& description = body.get<"description">();
        changes.push_back(Role::column<"description">().set_null_if_empty(description ? description->view() : std::string_view{}));
    }
    if (body.get<"status">()) {
        changes.push_back(Role::column<"status">().set(body.get<"status">()->view()));
    }
    if (body.get<"permissionCodes">()) {
        changes.push_back(Role::column<"permissions">().set(ruvia::db_expr::value(permissionsJson(body.get<"permissionCodes">())).cast(ruvia::db_data_type::jsonb)));
    }
    const bool changed = !changes.empty();
    (void)co_await infra::database::commitAndNotify(
        infra::database::onRow<Role>(c, id),
        [id, operatorId, &body, &changes, changed](ruvia::db_transaction& tx) -> ruvia::task<bool> {
            const bool vpnChanged = co_await verifyRoleChange(tx, id, operatorId, &body);
            if (changed) {
                changes.push_back(Role::column<"updated_at">().set_now());
                (void)co_await tx.repository<Role>().update(Role::column<"id">() == id, changes);
            }
            co_return vpnChanged;
        },
        [&](bool vpnChanged) {
            if (vpnChanged) {
                common::changed(c, message::vpn::kHubReleaseTopic);
            }
            if (changed) {
                common::changed(c, message::live::topic::kAuth);
            }
        }
    );
}

ruvia::task<void> RoleService::remove(ruvia::context& c, std::string_view id, std::string_view operatorId) {
    co_await ruvia::db(c).in_transaction([id, operatorId](ruvia::db_transaction& tx) -> ruvia::task<void> {
        (void)co_await verifyRoleChange(tx, id, operatorId, nullptr);
        if (co_await identity::hasRoleMembers(tx, id)) {
            service::common::fail(13004, "角色仍有用户使用，不能删除", 409);
        }
        const ruvia::db_assignment deletionChanges[]{
            entities::RoleEntity::column<"deleted_at">().set_now(),
            entities::RoleEntity::column<"updated_at">().set_now()
        };
        (void)co_await tx.repository<entities::RoleEntity>().update(
            entities::RoleEntity::column<"id">() == id,
            deletionChanges
        );
    });
    common::changed(c, message::live::topic::kAuth);
}

} // namespace service::role
