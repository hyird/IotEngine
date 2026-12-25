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
#include "service/entities/identity.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/security/password.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/dept/dept.service.h"
#include "service/modules/system/identity/identity.service.h"
#include "service/modules/system/role/role.service.h"
#include "service/modules/system/user/user.error.h"

namespace service::user {

namespace {

using Roles = role::RoleService;
using User = service::entities::UserEntity;
using Departments = dept::DeptService;

// 口令散列和等待目标锁都可能挂起，写入时不能沿用中间件先前的权限判断。
ruvia::task<service::common::Result<role::Authority>> writer(ruvia::db_transaction& tx, std::string_view operatorId, std::string_view permission) {
    auto actor = co_await Roles::authority(tx, operatorId);
    if (!actor) {
        co_return service::common::err(std::move(actor.error()));
    }
    if (!actor->allows(permission)) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    co_return std::move(*actor);
}

service::common::Result<void> ensureTargetManageable(const role::Authority& actor, const identity::Account& target, const role::Authority& held) {
    if (actor.superadmin) {
        return {};
    }
    if (target.username == "admin" || held.superadmin) {
        return service::common::err(service::common::kPermissionDeniedErrorCode, "无权操作超级管理员账号", 403);
    }
    for (const auto& permission : held.permissions) {
        if (permission == "*" || !actor.permissions.contains(permission)) {
            return service::common::err(service::common::kPermissionDeniedErrorCode, "无权操作权限范围高于自身的用户", 403);
        }
    }
    return {};
}

ruvia::task<service::common::Result<void>> validateRoles(ruvia::db_transaction& tx, const role::Authority& actor, const ruvia::model_array<ruvia::model_string>& ids, bool builtInAdmin) {
    const auto requested = co_await Roles::assignedAuthority(tx, ids);
    if (!requested) {
        co_return service::common::err(requested.error());
    }
    if (builtInAdmin && !requested->superadmin) {
        co_return service::common::err(12003, "不能移除内置管理员的超级管理员角色", 400);
    }
    if (actor.superadmin) {
        co_return service::common::Result<void>{};
    }
    if (requested->superadmin) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权分配超级管理员角色", 403);
    }
    for (const auto& permission : requested->permissions) {
        if (permission == "*" || !actor.permissions.contains(permission)) {
            co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权分配超出自身权限范围的角色", 403);
        }
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> validateDepartment(ruvia::db_transaction& tx, std::string_view departmentId) {
    if (!departmentId.empty() && !co_await Departments::enabled(tx, departmentId)) {
        co_return service::common::err(12006, "部门不存在或已禁用", 400);
    }
    co_return service::common::Result<void>{};
}

std::optional<std::string_view> fieldValue(const std::optional<ruvia::model_string>& value) {
    return value ? std::optional(value->view()) : std::nullopt;
}

} // namespace

ruvia::task<service::common::Result<UserPageDataDto>> UserService::list(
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
    auto [users, total] = co_await identity::userPage(database, pageSize, paging->offset, keyword, status, Departments::directoryQuery(Departments::Directory::All));
    co_await Roles::fillAssignments(database, users);
    UserPageDataDto result;
    result.set<"list">(std::move(users))
        .set<"total">(total)
        .set<"page">(page)
        .set<"pageSize">(pageSize)
        .set<"totalPages">(total == 0 ? 0 : 1 + (total - 1) / pageSize);
    co_return result;
}

ruvia::task<ruvia::model_boxed_array<identity::UserOptionDto>> UserService::options(
    ruvia::db_executor database,
    std::optional<std::string_view> keyword
) {
    return identity::enabledUsers(database, keyword, 100);
}

ruvia::task<service::common::Result<void>> UserService::create(service::middleware::RequestContext& c, const CreateUserBody& body) {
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
    auto database = db(c);
    const auto created = co_await infra::database::inTransaction(database, [&c, &account, &id, &body](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<void>> {
        const auto actor = co_await writer(tx, c.userId, "system:user:add");
        if (!actor) {
            co_return service::common::err(actor.error());
        }
        if (auto ok = co_await validateRoles(tx, *actor, body.get<"roleIds">(), false); !ok) {
            co_return service::common::err(std::move(ok.error()));
        }
        if (auto ok = co_await validateDepartment(tx, account.departmentId); !ok) {
            co_return service::common::err(std::move(ok.error()));
        }
        if (auto ok = co_await identity::createAccount(tx, id, account); !ok) {
            co_return service::common::err(std::move(ok.error()));
        }
        co_await identity::replaceRoles(tx, id, body.get<"roleIds">(), c.worker_state<service::common::UuidV7State>());
        co_return service::common::Result<void>{};
    });
    if (!created) {
        co_return service::common::err(created.error());
    }
    common::changed(c, message::live::topic::kAuth);
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> UserService::update(service::middleware::RequestContext& c, std::string_view id, const UpdateUserBody& body) {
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
    const auto revoked = co_await infra::database::commitAndNotify(
        infra::database::onRow<User>(c, id),
        [&c, id, &changes, changed, &body, &accessChanged](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<std::vector<std::string>>> {
            auto target = co_await identity::lockAccount(tx, id);
            if (!target) {
                co_return service::common::err(std::move(target.error()));
            }
            accessChanged = changes.status && *changes.status != target->status;
            const auto actor = co_await writer(tx, c.userId, "system:user:edit");
            if (!actor) {
                co_return service::common::err(actor.error());
            }
            const auto& roles = body.get<"roleIds">();
            if (!actor->superadmin || roles || changes.departmentId) {
                // The edit form may echo unchanged permissions with a nickname.
                ruvia::model_array<identity::RoleOptionDto> previous;
                const auto held = co_await Roles::authority(tx, target->id, Roles::Scope::ManagementTarget, roles ? &previous : nullptr);
                if (!held) {
                    co_return service::common::err(held.error());
                }
                if (auto manageable = ensureTargetManageable(*actor, *target, *held); !manageable) {
                    co_return service::common::err(std::move(manageable.error()));
                }
                if (changes.departmentId && held->departmentId != *changes.departmentId) {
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
            if (target->username == "admin" && changes.status && *changes.status != "enabled") {
                co_return service::common::err(12003, "内置管理员不能被禁用", 400);
            }
            if (body.get<"roleIds">()) {
                if (auto ok = co_await validateRoles(tx, *actor, *body.get<"roleIds">(), target->username == "admin"); !ok) {
                    co_return service::common::err(std::move(ok.error()));
                }
            }
            if (changes.departmentId) {
                if (auto ok = co_await validateDepartment(tx, *changes.departmentId); !ok) {
                    co_return service::common::err(std::move(ok.error()));
                }
            }
            if (changed) {
                if (auto ok = co_await identity::updateAccount(tx, target->id, changes); !ok) {
                    co_return service::common::err(std::move(ok.error()));
                }
            }
            if (body.get<"roleIds">()) {
                co_await identity::replaceRoles(tx, target->id, *body.get<"roleIds">(), c.worker_state<service::common::UuidV7State>());
            }
            if (changes.revokesSessions()) {
                co_return co_await auth::AuthService::revokeUserSessions(tx, c.worker_state<service::common::UuidV7State>(), target->id);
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
        }
    );
    if (!revoked) {
        co_return service::common::err(revoked.error());
    }
    if (!revoked->empty()) {
        auth::AuthService::invalidateLocal(c, *revoked);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> UserService::remove(service::middleware::RequestContext& c, std::string_view id) {
    const auto revoked = co_await infra::database::commitAndNotify(
        infra::database::onRow<User>(c, id),
        [&c, id](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<std::vector<std::string>>> {
            auto target = co_await identity::lockAccount(tx, id);
            if (!target) {
                co_return service::common::err(std::move(target.error()));
            }
            if (target->id == c.userId) {
                co_return service::common::err(12004, "不能删除当前登录用户", 400);
            }
            if (target->username == "admin") {
                co_return service::common::err(12004, "内置管理员不能删除", 400);
            }
            const auto actor = co_await writer(tx, c.userId, "system:user:delete");
            if (!actor) {
                co_return service::common::err(actor.error());
            }
            if (!actor->superadmin) {
                const auto held = co_await Roles::authority(tx, target->id, Roles::Scope::ManagementTarget);
                if (!held) {
                    co_return service::common::err(held.error());
                }
                if (auto manageable = ensureTargetManageable(*actor, *target, *held); !manageable) {
                    co_return service::common::err(std::move(manageable.error()));
                }
            }
            if (auto ok = co_await identity::deleteAccount(tx, target->id); !ok) {
                co_return service::common::err(std::move(ok.error()));
            }
            co_return co_await auth::AuthService::revokeUserSessions(tx, c.worker_state<service::common::UuidV7State>(), target->id);
        },
        [&](const auto& sessions) {
            if (!sessions.empty()) {
                common::outboxReady(c);
            }
            common::changed(c, message::vpn::kHubReleaseTopic);
            common::changed(c, message::live::topic::kAuth);
        }
    );
    if (!revoked) {
        co_return service::common::err(revoked.error());
    }
    if (!revoked->empty()) {
        auth::AuthService::invalidateLocal(c, *revoked);
    }
    co_return service::common::Result<void>{};
}

} // namespace service::user
