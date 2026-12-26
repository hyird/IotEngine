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

#include "service/common/database/entity_patch.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/entities/identity.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/dept/dept.service.h"
#include "service/modules/system/identity/identity.service.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/role/role.error.h"

namespace service::role {

namespace {

namespace sql = service::common::database;

ruvia::db_query_builder<service::entities::RoleEntity> roleSelect(ruvia::db_executor database) {
    auto roles = database.repository<service::entities::RoleEntity>().query_builder("role");
    roles.select({ { "id" }, { "name" }, { "code" }, service::entities::RoleEntity::column<"description">("role").coalesce(""), { "status" }, { "permissions", service::entities::RoleEntity::column<"permissions">("role").to_expr().cast(ruvia::db_data_type::text) }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::RoleEntity::column<"created_at">("role").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { service::entities::RoleEntity::column<"updated_at">("role").to_expr() }) } });
    return roles;
}

using Role = service::entities::RoleEntity;
using Dept = dept::DeptService;

service::common::Result<void> collectAuthority(Authority& result, std::string_view code, std::string_view permissions) {
    result.superadmin |= code == kSuperAdminRoleCode;
    auto parsed = parsePermissions(permissions);
    if (!parsed) {
        return service::common::err(std::move(parsed.error()));
    }
    for (const auto& entry : *parsed) {
        result.permissions.emplace(entry.view());
    }
    return {};
}

template <typename Database>
ruvia::task<service::common::Result<Authority>> loadAuthority(Database database, std::string_view userId, RoleService::Scope scope, ruvia::model_array<identity::RoleOptionDto>* roles) {
    using Scope = RoleService::Scope;
    auto query = database.template repository<Role>().query_builder("member");
    const auto departmentId = ruvia::db_expr::table_column("member", "department_id");
    const bool withDepartment = scope == Scope::Device || scope == Scope::Resource;
    const auto memberId = ruvia::db_expr::table_column("member", "user_id");
    query.with("member", identity::membershipsQuery(scope != Scope::ManagementTarget)).from_cte("member").template join<Role>(ruvia::db_join_type::left, "r", Role::column<"id">("r").to_expr() == ruvia::db_expr::table_column("member", "role_id") && Role::column<"status">("r") == "enabled" && Role::column<"deleted_at">("r").is_null()).where(memberId == sql::uuid(userId));
    if (withDepartment) {
        query.left_join(Dept::directoryQuery(scope == Scope::Device ? Dept::Directory::Enabled : Dept::Directory::Existing), "d", ruvia::db_expr::table_column("d", "id") == departmentId);
    }
    const auto enabledDepartmentPath = scope == Scope::Device
        ? sql::emptyText("materialized_path", "d")
        : withDepartment
        ? ruvia::db_expr::case_when(
              { { ruvia::db_expr::table_column("d", "status") == "enabled", sql::emptyText("materialized_path", "d") } },
              sql::text("")
          )
        : sql::text("");
    query.select({ Role::column<"code">("r").coalesce_text(), Role::column<"permissions">("r").coalesce_text(), { "department_id", scope == Scope::Device ? sql::emptyText("id", "d") : sql::emptyText("department_id", "member") }, { "department_path", withDepartment ? sql::emptyText("materialized_path", "d") : sql::text("") }, { "enabled_department_path", enabledDepartmentPath }, { "id", roles ? sql::emptyText("id", "r") : sql::text("") }, { "name", roles ? sql::emptyText("name", "r") : sql::text("") } });
    if (roles) {
        query.order_by(Role::column<"id">("r").asc());
    }
    const auto rows = co_await query.template get_many<entities::GrantedRole>();
    if (rows.empty()) {
        if (scope == Scope::Device) {
            co_return service::common::err(service::common::kTokenInvalidErrorCode, "用户状态无效", 401);
        }
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    Authority result;
    result.departmentId = rows[0].template get<"department_id">();
    result.departmentPath = rows[0].template get<"department_path">();
    result.enabledDepartmentPath = rows[0].template get<"enabled_department_path">();
    for (const auto& row : rows) {
        const auto& code = row.template get<"code">();
        if (code.empty()) {
            continue;
        }
        if (auto collected = collectAuthority(result, code, row.template get<"permissions">()); !collected) {
            co_return service::common::err(std::move(collected.error()));
        }
        if (roles) {
            roles->emplace_back(ruvia::from_entity<identity::RoleOptionDto>(row));
        }
    }
    co_return result;
}

service::common::Result<void> ensurePermissionsGrantable(const Authority& held, const ruvia::model_array<ruvia::model_string>& requested) {
    if (held.superadmin) {
        return {};
    }
    for (const auto& permission : requested) {
        const auto value = permission.view();
        if (value == "*" || !held.permissions.contains(value)) {
            return service::common::err(service::common::kPermissionDeniedErrorCode, "无权授予通配符或超出自身范围的权限", 403);
        }
    }
    return {};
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

ruvia::task<service::common::Result<bool>> verifyRoleChange(ruvia::db_transaction& tx, std::string_view id, std::string_view operatorId, const UpdateRoleBody* body) {
    auto query = tx.repository<Role>().query_builder();
    query.select({ { "code" }, { "permissions" }, { "status" } })
        .where(sql::activeId<Role>(id))
        .lock({ .mode_ = ruvia::db_row_lock::update });
    const auto role = co_await query.get_first();
    if (!role) {
        co_return service::common::err(13001, "角色不存在", 404);
    }
    if (role->get<"code">() == kSuperAdminRoleCode) {
        co_return service::common::err(13003, body ? "内置超级管理员角色不能修改" : "内置超级管理员角色不能删除", 400);
    }
    const auto held = co_await RoleService::authority(tx, operatorId);
    if (!held) {
        co_return service::common::err(held.error());
    }
    const auto current = parsePermissions(role->get<"permissions">());
    if (!current) {
        co_return service::common::err(current.error());
    }
    if (auto grantable = ensurePermissionsGrantable(*held, *current); !grantable) {
        co_return service::common::err(std::move(grantable.error()));
    }
    if (!body) {
        co_return false;
    }
    const auto& permissions = body->get<"permissionCodes">();
    if (permissions) {
        if (auto grantable = ensurePermissionsGrantable(*held, *permissions); !grantable) {
            co_return service::common::err(std::move(grantable.error()));
        }
    }
    const auto before = role->get<"status">() == "enabled" ? vpnPermissions(*current) : std::array<bool, 3>{};
    const auto& status = body->get<"status">();
    const bool enabled = status ? status->view() == "enabled" : role->get<"status">() == "enabled";
    co_return before != (enabled ? vpnPermissions(permissions ? *permissions : *current) : std::array<bool, 3>{});
}

ruvia::task<service::common::Result<void>> ensureCodeAvailable(
    ruvia::db_executor database,
    std::string_view code,
    std::optional<std::string_view> excludedId
) {
    ruvia::db_find_options options;
    options.where_ = service::entities::RoleEntity::column<"code">() == code;
    if (excludedId) {
        options.where_ = std::move(options.where_) && service::entities::RoleEntity::column<"id">() != *excludedId;
    }
    if (co_await database.repository<service::entities::RoleEntity>().exists(options)) {
        co_return service::common::err(13002, "角色编码已存在", 409);
    }
    co_return service::common::Result<void>{};
}

} // namespace

ruvia::task<service::common::Result<Authority>> RoleService::authority(ruvia::db_executor database, std::string_view userId, Scope scope, ruvia::model_array<identity::RoleOptionDto>* roles) {
    return loadAuthority<ruvia::db_executor>(std::move(database), userId, scope, roles);
}

ruvia::task<service::common::Result<Authority>> RoleService::authority(ruvia::db_transaction& tx, std::string_view userId, Scope scope, ruvia::model_array<identity::RoleOptionDto>* roles) {
    return loadAuthority<ruvia::db_transaction&>(tx, userId, scope, roles);
}

ruvia::task<service::common::Result<Authority>> RoleService::assignedAuthority(ruvia::db_transaction& tx, const ruvia::model_array<ruvia::model_string>& roleIds) {
    Authority result;
    if (roleIds.empty()) {
        co_return result;
    }
    std::set<std::string_view, std::less<>> seenRoleIds;
    std::vector<ruvia::db_expr> roleIdExprs;
    roleIdExprs.reserve(roleIds.size());
    for (const auto& roleId : roleIds) {
        const auto roleIdView = roleId.view();
        if (auto valid = service::common::checkUuid(12005, roleIdView, "角色 ID 必须是 UUID"); !valid) {
            co_return service::common::err(std::move(valid.error()));
        }
        if (!seenRoleIds.emplace(roleIdView).second) {
            co_return service::common::err(12005, "角色不能重复", 400);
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
        co_return service::common::err(12005, "包含无效角色", 400);
    }
    for (const auto& role : roles) {
        if (auto collected = collectAuthority(result, role.get<"code">(), role.get<"permissions">()); !collected) {
            co_return service::common::err(std::move(collected.error()));
        }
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

ruvia::task<service::common::Result<RolePageDataDto>> RoleService::list(
    ruvia::db_executor database,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> keyword,
    std::optional<std::string_view> status
) {
    const auto paging = service::common::tryNormalizePage(page, pageSize);
    if (!paging) {
        co_return service::common::err(paging.error());
    }
    page = paging->page;
    pageSize = paging->pageSize;
    auto where = service::entities::RoleEntity::column<"deleted_at">().is_null();
    if (keyword && !keyword->empty()) {
        const auto pattern = "%" + std::string(*keyword) + "%";
        where = std::move(where) && (ruvia::pg_column<service::entities::RoleEntity, "name">().ilike(pattern) || ruvia::pg_column<service::entities::RoleEntity, "code">().ilike(pattern));
    }
    if (status && (*status == "enabled" || *status == "disabled")) {
        where = std::move(where) && service::entities::RoleEntity::column<"status">() == *status;
    }
    auto query = roleSelect(database);
    query.where(std::move(where))
        .order_by(ruvia::db_expr::column(service::entities::RoleEntity::column_name<"id">()), ruvia::order_direction::desc)
        .limit(pageSize)
        .offset(paging->offset);
    const auto [rows, count] = co_await query.get_many_and_count();
    const auto total = static_cast<std::int64_t>(count);

    ruvia::model_boxed_array<RoleItemDto> roles;
    roles.reserve(rows.size());
    for (const auto& row : rows) {
        auto& role = roles.emplace_back(ruvia::from_entity<RoleItemDto>(row));
        auto permissions = parsePermissions(row.get<"permissions">());
        if (!permissions) {
            co_return service::common::err(std::move(permissions.error()));
        }
        std::sort(permissions->begin(), permissions->end(), [](const auto& lhs, const auto& rhs) {
            return lhs.view() < rhs.view();
        });
        role.set<"permissionCodes">(std::move(*permissions));
    }
    RolePageDataDto result;
    result.set<"list">(std::move(roles))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total == 0 ? 0 : 1 + (total - 1) / pageSize);
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<identity::RoleOptionDto>> RoleService::options(ruvia::db_executor database) {
    auto query = database.repository<Role>().query_builder();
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

ruvia::task<service::common::Result<void>> RoleService::create(service::middleware::RequestContext& c, const CreateRoleBody& body) {
    const auto code = body.get<"code">().view();
    if (code == kSuperAdminRoleCode) {
        co_return service::common::err(13003, "不能创建内置超级管理员角色", 400);
    }
    if (auto available = co_await ensureCodeAvailable(db(c), code, std::nullopt); !available) {
        co_return service::common::err(std::move(available.error()));
    }
    const auto& permissions = body.get<"permissionCodes">();
    if (permissions) {
        const auto held = co_await authority(db(c), c.userId);
        if (!held) {
            co_return service::common::err(held.error());
        }
        if (auto grantable = ensurePermissionsGrantable(*held, *permissions); !grantable) {
            co_return service::common::err(std::move(grantable.error()));
        }
    }
    auto encodedPermissions = permissionsJson(permissions);
    if (!encodedPermissions) {
        co_return service::common::err(std::move(encodedPermissions.error()));
    }
    service::entities::RoleEntity role;
    ruvia::apply_model_patch(role, body);
    role.set<"permissions">(std::move(*encodedPermissions));
    role.set<"id">(service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>()));
    if (body.get<"description">() && body.get<"description">()->empty()) {
        role.set_null<"description">();
    }
    (void)co_await db(c).repository<service::entities::RoleEntity>().insert(role);
    common::changed(c, message::live::topic::kAuth);
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> RoleService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateRoleBody& body) {
    if (body.get<"code">() && body.get<"code">()->view() == service::role::kSuperAdminRoleCode) {
        co_return service::common::err(13003, "不能修改为内置超级管理员角色编码", 400);
    }
    if (body.get<"code">()) {
        if (auto available = co_await ensureCodeAvailable(db(c), body.get<"code">()->view(), id); !available) {
            co_return service::common::err(std::move(available.error()));
        }
    }

    Role patchTemplate;
    ruvia::apply_model_patch(patchTemplate, body);
    if (body.is_present<"description">() && (!body.get<"description">() || body.get<"description">()->empty())) {
        patchTemplate.set_null<"description">();
    }
    std::optional<std::string> nextPermissions;
    if (body.get<"permissionCodes">()) {
        auto encoded = permissionsJson(body.get<"permissionCodes">());
        if (!encoded) {
            co_return service::common::err(std::move(encoded.error()));
        }
        nextPermissions = std::move(*encoded);
    }

    struct RoleUpdateOutcome final {
        bool vpnChanged{};
        bool changed{};
    };

    const auto outcome = co_await infra::database::commitAndNotify(
        infra::database::onRow<Role>(c, id),
        [&c, id, &body, &patchTemplate, &nextPermissions](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<RoleUpdateOutcome>> {
            const auto vpnChanged = co_await verifyRoleChange(tx, id, c.userId, &body);
            if (!vpnChanged) {
                co_return service::common::err(vpnChanged.error());
            }
            auto currentQuery = tx.repository<Role>().query_builder();
            currentQuery.where(Role::column<"id">() == id).and_where(Role::column<"deleted_at">().is_null());
            const auto current = co_await currentQuery.get_first();
            auto patch = patchTemplate.clone();
            if (current) {
                service::common::discardUnchangedColumns(patch, *current);
            }
            const bool permissionsChanged = nextPermissions.has_value() && (!current || current->get<"permissions">() != *nextPermissions);
            if (!patch.is_dirty() && !permissionsChanged) {
                co_return RoleUpdateOutcome{ .vpnChanged = *vpnChanged, .changed = false };
            }
            auto update = tx.repository<Role>().update_builder();
            if (patch.is_dirty()) {
                update.set(patch);
            }
            if (permissionsChanged) {
                update.set(Role::column<"permissions">().set(ruvia::db_expr::value(*nextPermissions).cast(ruvia::db_data_type::jsonb)));
            }
            update.set(Role::column<"updated_at">().set_now()).where(Role::column<"id">() == id);
            (void)co_await update.execute();
            co_return RoleUpdateOutcome{ .vpnChanged = *vpnChanged, .changed = true };
        },
        [&](const RoleUpdateOutcome& updated) {
            if (updated.vpnChanged) {
                common::changed(c, message::vpn::kHubReleaseTopic);
            }
            if (updated.changed) {
                common::changed(c, message::live::topic::kAuth);
            }
        }
    );
    if (!outcome) {
        co_return service::common::err(outcome.error());
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> RoleService::remove(service::middleware::RequestContext& c, std::string_view id) {
    auto database = db(c);
    const auto removed = co_await infra::database::inTransaction(database, [&c, id](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<void>> {
        const auto verified = co_await verifyRoleChange(tx, id, c.userId, nullptr);
        if (!verified) {
            co_return service::common::err(verified.error());
        }
        if (co_await identity::hasRoleMembers(tx, id)) {
            co_return service::common::err(13004, "角色仍有用户使用，不能删除", 409);
        }
        const ruvia::db_assignment deletionChanges[]{
            service::entities::RoleEntity::column<"deleted_at">().set_now(),
            service::entities::RoleEntity::column<"updated_at">().set_now()
        };
        (void)co_await tx.repository<service::entities::RoleEntity>().update(
            service::entities::RoleEntity::column<"id">() == id,
            deletionChanges
        );
        co_return service::common::Result<void>{};
    });
    if (!removed) {
        co_return service::common::err(removed.error());
    }
    common::changed(c, message::live::topic::kAuth);
    co_return service::common::Result<void>{};
}

} // namespace service::role
