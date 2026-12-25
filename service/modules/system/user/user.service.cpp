#include "service/modules/system/user/user.service.h"

#include <algorithm>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_installer.h>

#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/infra/database/commit.h"
#include "service/infra/security/password.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/dept/dept.service.h"
#include "service/modules/system/identity/identity.service.h"
#include "service/modules/system/identity/identity.tables.entity.h"
#include "service/modules/system/role/role.service.h"
#include "service/modules/system/user/user.error.h"

namespace service::user {

namespace {

using Roles = role::RoleService;
using User = identity::entities::UserEntity;
using Departments = dept::DeptService;

// 口令散列和等待目标锁都可能挂起，写入时不能沿用中间件先前的权限判断。
ruvia::task<role::Authority> writer(ruvia::db_transaction& tx, std::string_view operatorId, std::string_view permission) {
    auto actor = co_await Roles::authority(tx, operatorId);
    if (!actor.allows(permission)) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    co_return actor;
}

void ensureTargetManageable(const role::Authority& actor, const identity::Account& target, const role::Authority& held) {
    if (actor.superadmin) {
        return;
    }
    if (target.username == "admin" || held.superadmin) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权操作超级管理员账号", 403);
    }
    for (const auto& permission : held.permissions) {
        if (permission == "*" || !actor.permissions.contains(permission)) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权操作权限范围高于自身的用户", 403);
        }
    }
}

ruvia::task<void> validateRoles(ruvia::db_transaction& tx, const role::Authority& actor, const ruvia::model_array<ruvia::model_string>& ids, bool builtInAdmin) {
    const auto requested = co_await Roles::assignedAuthority(tx, ids);
    if (builtInAdmin && !requested.superadmin) {
        service::common::fail(12003, "不能移除内置管理员的超级管理员角色", 400);
    }
    if (actor.superadmin) {
        co_return;
    }
    if (requested.superadmin) {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权分配超级管理员角色", 403);
    }
    for (const auto& permission : requested.permissions) {
        if (permission == "*" || !actor.permissions.contains(permission)) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权分配超出自身权限范围的角色", 403);
        }
    }
}

ruvia::task<void> validateDepartment(ruvia::db_transaction& tx, std::string_view departmentId) {
    if (!departmentId.empty() && !co_await Departments::enabled(tx, departmentId)) {
        service::common::fail(12006, "部门不存在或已禁用", 400);
    }
}

std::optional<std::string_view> fieldValue(const std::optional<ruvia::model_string>& value) {
    return value ? std::optional(value->view()) : std::nullopt;
}

} // namespace

ruvia::task<UserPageDataDto> UserService::list(
    ruvia::context& c,
    std::int64_t page,
    std::int64_t pageSize,
    std::optional<std::string_view> keyword,
    std::optional<std::string_view> status
) {
    const auto paging = service::common::normalizePage(page, pageSize);
    page = paging.page;
    pageSize = paging.pageSize;
    auto [users, total] = co_await identity::userPage(ruvia::db(c), pageSize, paging.offset, keyword, status, Departments::directoryQuery(Departments::Directory::All));
    co_await Roles::fillAssignments(ruvia::db(c), users);
    UserPageDataDto result;
    result.set<"list">(std::move(users))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total == 0 ? 0 : 1 + (total - 1) / pageSize);
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<identity::UserOptionDto>> UserService::options(
    ruvia::context& c,
    std::optional<std::string_view> keyword
) {
    return identity::enabledUsers(ruvia::db(c), keyword, 100);
}

ruvia::task<void> UserService::create(ruvia::context& c, const CreateUserBody& body, std::string_view operatorId) {
    const auto username = body.get<"username">().view();
    const std::string passwordHash =
        co_await service::infra::hashPasswordAsync(c.worker(), std::string(body.get<"password">().view()), c.stop_token());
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
    const auto id = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const identity::NewAccount account{ username, passwordHash, nickname, phone, email, status, departmentId };
    co_await ruvia::db(c).in_transaction([&c, &account, &id, &body, operatorId](ruvia::db_transaction& tx) -> ruvia::task<void> {
        const auto actor = co_await writer(tx, operatorId, "system:user:add");
        co_await validateRoles(tx, actor, body.get<"roleIds">(), false);
        co_await validateDepartment(tx, account.departmentId);
        co_await identity::createAccount(tx, id, account);
        co_await identity::replaceRoles(tx, id, body.get<"roleIds">(), c.worker_state<service::common::UuidV7State>());
    });
    common::changed(c, message::live::topic::kAuth);
}

ruvia::task<void> UserService::update(ruvia::context& c, std::string_view id, const UpdateUserBody& body, std::string_view operatorId) {
    identity::AccountChanges changes;
    if (body.is_present<"nickname">()) {
        changes.nickname.emplace(fieldValue(body.get<"nickname">()));
    }
    if (body.is_present<"phone">()) {
        changes.phone.emplace(fieldValue(body.get<"phone">()));
    }
    if (body.is_present<"email">()) {
        changes.email.emplace(fieldValue(body.get<"email">()));
    }
    changes.status = fieldValue(body.get<"status">());
    if (body.get<"password">()) {
        changes.passwordHash = co_await service::infra::hashPasswordAsync(c.worker(), std::string(body.get<"password">()->view()), c.stop_token());
    }
    if (body.is_present<"departmentId">()) {
        changes.departmentId = fieldValue(body.get<"departmentId">()).value_or("");
    }
    const bool changed = changes.nickname || changes.phone || changes.email || changes.status || changes.passwordHash || changes.departmentId;
    bool accessChanged = false;
    const auto revoked = co_await infra::database::commitAndNotify(infra::database::onRow<User>(c, id), [&c, id, operatorId, &changes, changed, &body, &accessChanged](ruvia::db_transaction& tx) -> ruvia::task<std::vector<std::string>> {
        auto target = co_await identity::lockAccount(tx, id);
        accessChanged = changes.status && *changes.status != target.status;
        const auto actor = co_await writer(tx, operatorId, "system:user:edit");
        const auto& roles = body.get<"roleIds">();
        if (!actor.superadmin || roles || changes.departmentId) {
            // The edit form may echo unchanged permissions with a nickname.
            ruvia::model_array<identity::RoleOptionDto> previous;
            const auto held = co_await Roles::authority(tx, target.id, Roles::Scope::ManagementTarget, roles ? &previous : nullptr);
            ensureTargetManageable(actor, target, held);
            if (changes.departmentId && held.departmentId != *changes.departmentId) {
                accessChanged = true;
            }
            if (roles && !accessChanged) {
                std::set<std::string_view> assigned;
                for (const auto& role : previous) {
                    assigned.insert(role.get<"id">()->view());
                }
                accessChanged = assigned.size() != roles->size() || std::ranges::any_of(*roles, [&](const auto& role) {
                                    return !assigned.contains(role.view());
                                });
            }
        }
        if (target.username == "admin" && changes.status && *changes.status != "enabled") {
            service::common::fail(12003, "内置管理员不能被禁用", 400);
        }
        if (body.get<"roleIds">()) {
            co_await validateRoles(tx, actor, *body.get<"roleIds">(), target.username == "admin");
        }
        if (changes.departmentId) {
            co_await validateDepartment(tx, *changes.departmentId);
        }
        if (changed) {
            co_await identity::updateAccount(tx, target.id, changes);
        }
        if (body.get<"roleIds">()) {
            co_await identity::replaceRoles(tx, target.id, *body.get<"roleIds">(), c.worker_state<service::common::UuidV7State>());
        }
        if (changes.revokesSessions()) {
            co_return co_await auth::AuthService::revokeUserSessions(tx, c.worker_state<service::common::UuidV7State>(), target.id);
        }
        co_return std::vector<std::string>{};
    },
                                                                   [&](const auto& sessions) {
                                                                       if (!sessions.empty()) {
                                                                           common::outboxReady(c);
                                                                       }
                                                                       if (accessChanged) {
                                                                           common::changed(c, message::vpn::kHubReleaseTopic);
                                                                       }
                                                                       if (accessChanged || changes.revokesSessions()) {
                                                                           common::changed(c, message::live::topic::kAuth);
                                                                       } else if (changes.nickname || changes.phone || changes.email) {
                                                                           common::changed(c, message::live::topic::kUserProfile, id);
                                                                       }
                                                                   });
    if (!revoked.empty()) {
        auth::AuthService::invalidateLocal(c, revoked);
    }
}

ruvia::task<void> UserService::remove(ruvia::context& c, std::string_view id, std::string_view operatorId) {
    const auto revoked = co_await infra::database::commitAndNotify(infra::database::onRow<User>(c, id), [&c, id, operatorId](ruvia::db_transaction& tx) -> ruvia::task<std::vector<std::string>> {
        auto target = co_await identity::lockAccount(tx, id);
        if (target.id == operatorId) {
            service::common::fail(12004, "不能删除当前登录用户", 400);
        }
        if (target.username == "admin") {
            service::common::fail(12004, "内置管理员不能删除", 400);
        }
        const auto actor = co_await writer(tx, operatorId, "system:user:delete");
        if (!actor.superadmin) {
            const auto held = co_await Roles::authority(tx, target.id, Roles::Scope::ManagementTarget);
            ensureTargetManageable(actor, target, held);
        }
        co_await identity::deleteAccount(tx, target.id);
        co_return co_await auth::AuthService::revokeUserSessions(tx, c.worker_state<service::common::UuidV7State>(), target.id);
    },
                                                                   [&](const auto& sessions) {
                                                                       if (!sessions.empty()) {
                                                                           common::outboxReady(c);
                                                                       }
                                                                       common::changed(c, message::vpn::kHubReleaseTopic);
                                                                       common::changed(c, message::live::topic::kAuth);
                                                                   });
    if (!revoked.empty()) {
        auth::AuthService::invalidateLocal(c, revoked);
    }
}

} // namespace service::user
