#include "service/modules/system/identity/identity.service.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/entities/identity.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/security/password.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/identity/identity.entity.h"

namespace service::identity {

namespace {

namespace sql = service::common::database;
using User = service::entities::UserEntity;
using Membership = service::entities::UserRoleEntity;

Account accountOf(const User& row) {
    return { row.get<"id">(), row.get<"username">(), row.is_null<"nickname">() ? std::string{} : row.get<"nickname">(), row.get<"status">(), row.get<"token_version">() };
}

ruvia::db_predicate sessionOwner(std::string_view id, std::int64_t version) {
    return sql::activeId<User>(id) && User::column<"status">() == "enabled" && User::column<"token_version">() == version;
}

} // namespace

ruvia::task<bool> bootstrapInitialAdmin(ruvia::db_executor database, const std::string& password) {
    co_return co_await service::infra::database::inTransaction(database, [&password](ruvia::db_transaction& tx) -> ruvia::task<bool> {
        co_await ruvia::pg_transaction(tx).advisory_lock(service::message::lock::kAdminBootstrap);
        if (co_await tx.repository<User>().exists({ .where_ = User::column<"deleted_at">().is_null() })) {
            co_return false;
        }
        if (password.empty()) {
            throw std::invalid_argument("IOT_INITIAL_ADMIN_PASSWORD is required to initialize the first administrator");
        }
        service::common::UuidV7State uuidState;
        const auto id = service::infra::nextUuidV7(uuidState);
        const auto passwordHash = service::infra::hashPassword(password);
        const NewAccount admin{ "admin", passwordHash, "系统管理员", {}, {}, "enabled", {} };
        const auto created = co_await createAccount(tx, id, admin);
        if (!created) {
            throw std::runtime_error(created.error().message);
        }
        Membership binding;
        binding.set<"id">(service::infra::nextUuidV7(uuidState));
        binding.set<"user_id">(id);
        binding.set<"role_id">("00000000-0000-7000-8000-000000000001");
        (void)co_await tx.repository<Membership>().insert(binding);
        co_return true;
    });
}

ruvia::task<std::optional<LoginCredentials>> loginCredentials(ruvia::db_executor database, std::string_view username) {
    auto query = database.repository<User>().query_builder();
    query.select({ { "id" }, { "password_hash" }, { "token_version" }, { "status" } })
        .where(User::column<"username">() == username && User::column<"deleted_at">().is_null());
    const auto row = co_await query.get_first();
    if (!row) {
        co_return std::nullopt;
    }
    co_return LoginCredentials{ row->get<"id">(), row->get<"password_hash">(), row->get<"token_version">(), row->get<"status">() == "enabled" };
}

ruvia::task<std::optional<Account>> account(ruvia::db_executor database, std::string_view userId) {
    auto query = database.repository<User>().query_builder();
    query.select({ { "id" }, { "username" }, { "nickname" }, { "status" }, { "token_version" } }).where(sql::activeId<User>(userId));
    const auto row = co_await query.get_first();
    if (!row) {
        co_return std::nullopt;
    }
    co_return accountOf(*row);
}

ruvia::task<service::common::Result<Account>> lockAccount(ruvia::db_transaction& tx, std::string_view userId) {
    auto query = tx.repository<User>().query_builder();
    query.select({ { "id" }, { "username" }, { "nickname" }, { "status" }, { "token_version" } })
        .where(sql::activeId<User>(userId))
        .lock({ .mode_ = ruvia::db_row_lock::update });
    const auto row = co_await query.get_first();
    if (!row) {
        co_return service::common::err(12001, "用户不存在", 404);
    }
    co_return accountOf(*row);
}

// 口令校验在事务外完成。写会话前重新验证版本，并始终先锁用户再锁会话。
ruvia::task<std::optional<Account>> lockSessionOwner(ruvia::db_transaction& tx, std::string_view userId, std::int64_t tokenVersion) {
    auto query = tx.repository<User>().query_builder();
    query.select({ { "id" }, { "username" }, { "nickname" }, { "status" }, { "token_version" } })
        .where(sessionOwner(userId, tokenVersion))
        .lock({ .mode_ = ruvia::db_row_lock::share });
    const auto row = co_await query.get_first();
    if (!row) {
        co_return std::nullopt;
    }
    co_return accountOf(*row);
}

ruvia::db_query sessionOwnerQuery(std::string_view userId, std::int64_t tokenVersion) {
    ruvia::db_query result;
    result.select(User::column<"id">().to_expr()).from(User::table_name()).where(sessionOwner(userId, tokenVersion));
    return result;
}

ruvia::task<bool> userExists(ruvia::db_executor database, std::string_view userId) {
    co_return co_await database.repository<User>().exists({ .where_ = sql::activeId<User>(userId) });
}

ruvia::task<bool> enabledUserExists(ruvia::db_transaction& tx, std::string_view userId) {
    co_return co_await tx.repository<User>().exists({ .where_ = sql::activeId<User>(userId) && User::column<"status">() == "enabled" });
}

ruvia::task<bool> hasRoleMembers(ruvia::db_transaction& tx, std::string_view roleId) {
    auto query = tx.repository<Membership>().query_builder("m");
    query.join<User>(ruvia::db_join_type::inner, "u", User::column<"id">("u") == Membership::column<"user_id">("m"))
        .where(Membership::column<"role_id">("m") == roleId && User::column<"deleted_at">("u").is_null());
    co_return co_await query.get_exists();
}

ruvia::db_query membershipsQuery(bool enabledUsersOnly) {
    ruvia::db_query query;
    query.select({ User::column<"id">("u").as("user_id"), User::column<"department_id">("u").to_expr(), Membership::column<"role_id">("m").to_expr() })
        .from(User::table_name(), "u")
        .join(ruvia::db_join_type::left, Membership::table_name(), "m", User::column<"id">("u") == Membership::column<"user_id">("m"))
        .where(User::column<"deleted_at">("u").is_null());
    if (enabledUsersOnly) {
        query.and_where(User::column<"status">("u") == "enabled");
    }
    return query;
}

ruvia::db_query userNamesQuery(bool includeDeleted) {
    ruvia::db_query query;
    query.select({ User::column<"id">().to_expr(), User::column<"nickname">().to_expr(), User::column<"username">().to_expr() }).from(User::table_name());
    if (!includeDeleted) {
        query.where(User::column<"deleted_at">().is_null());
    }
    return query;
}

ruvia::db_query shareUsersQuery(const ruvia::db_query& owner) {
    ruvia::db_query users;
    users.select({ sql::text("user"), sql::text(User::column<"id">().to_expr()), ruvia::db_expr::coalesce({ ruvia::db_expr::null_if(User::column<"nickname">().to_expr(), ruvia::db_expr::value("")), User::column<"username">().to_expr() }) })
        .from(User::table_name())
        .where(User::column<"status">() == "enabled" && User::column<"deleted_at">().is_null() && User::column<"id">().to_expr() != ruvia::db_expr::subquery(owner));
    return users;
}

ruvia::task<UserPage> userPage(ruvia::db_executor database, std::int64_t limit, std::int64_t offset, std::optional<std::string_view> keyword, std::optional<std::string_view> status, const ruvia::db_query& departmentNames) {
    auto where = User::column<"deleted_at">().is_null();
    if (keyword && !keyword->empty()) {
        const auto pattern = "%" + std::string(*keyword) + "%";
        where =
            std::move(where) && (ruvia::pg_column<User, "username">().ilike(pattern) || ruvia::pg_column<User, "nickname">().ilike(pattern) || ruvia::pg_column<User, "email">().ilike(pattern));
    }
    if (status && (*status == "enabled" || *status == "disabled")) {
        where = std::move(where) && User::column<"status">() == *status;
    }
    auto query = database.repository<User>().query_builder("u");
    query.select({ User::column<"id">("u").select(), User::column<"username">("u").select(), User::column<"nickname">("u").coalesce_text(), User::column<"phone">("u").coalesce_text(), User::column<"email">("u").coalesce_text(), User::column<"status">("u").select(), User::column<"department_id">("u").coalesce_text(), { "department_name", sql::emptyText("name", "d") }, { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { User::column<"created_at">("u").to_expr() }) }, { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { User::column<"updated_at">("u").to_expr() }) } });
    query.left_join(departmentNames, "d", ruvia::db_expr::table_column("d", "id") == User::column<"department_id">("u").to_expr());
    query.where(std::move(where)).order_by(User::column<"id">("u").desc()).limit(limit).offset(offset);
    const auto [rows, count] = co_await query.get_many_and_count<entities::UserDetails>();
    UserPage page;
    page.total = static_cast<std::int64_t>(count);
    page.users.reserve(rows.size());
    for (const auto& row : rows) {
        page.users.emplace_back(ruvia::from_entity<UserItemDto>(row));
    }
    co_return page;
}

ruvia::task<ruvia::model_boxed_array<UserOptionDto>> enabledUsers(ruvia::db_executor database, std::optional<std::string_view> keyword, std::int64_t limit) {
    auto where = User::column<"deleted_at">().is_null() &&
        User::column<"status">() == "enabled";
    if (keyword && !keyword->empty()) {
        const auto pattern = "%" + std::string(*keyword) + "%";
        where = std::move(where) && (ruvia::pg_column<User, "username">().ilike(pattern) || ruvia::pg_column<User, "nickname">().ilike(pattern));
    }
    auto query = database.repository<User>().query_builder();
    query.select({ { "id" }, { "username" }, User::column<"nickname">().coalesce_text() })
        .where(std::move(where))
        .order_by(User::column<"username">().asc())
        .limit(limit);
    const auto rows = co_await query.get_many();
    ruvia::model_boxed_array<UserOptionDto> result;
    result.reserve(rows.size());
    for (const auto& row : rows) {
        result.emplace_back(ruvia::from_entity<UserOptionDto>(row));
    }
    co_return result;
}

ruvia::task<service::common::Result<void>> createAccount(ruvia::db_transaction& tx, std::string_view id, const NewAccount& account) {
    const auto& [username, passwordHash, nickname, phone, email, status, departmentId] = account;
    if (co_await tx.repository<User>().exists({ .where_ = User::column<"username">() == username && User::column<"deleted_at">().is_null() })) {
        co_return service::common::err(12002, "用户名已存在", 409);
    }
    User user;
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
    (void)co_await tx.repository<User>().insert(user);
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> updateAccount(ruvia::db_transaction& tx, std::string_view id, const AccountChanges& changes) {
    auto update = tx.repository<User>().update_builder();
    if (changes.nickname) {
        update.set(*changes.nickname ? User::column<"nickname">().set(**changes.nickname) : User::column<"nickname">().set_null());
    }
    if (changes.email) {
        update.set(*changes.email ? User::column<"email">().set(**changes.email) : User::column<"email">().set_null());
    }
    if (changes.phone) {
        update.set(*changes.phone ? User::column<"phone">().set(**changes.phone) : User::column<"phone">().set_null());
    }
    if (changes.status) {
        update.set(User::column<"status">().set(ruvia::db_expr::value(*changes.status).cast({ .custom_name_ = "status_enum" })));
    }
    if (changes.passwordHash) {
        update.set(User::column<"password_hash">().set(*changes.passwordHash));
    }
    if (changes.departmentId) {
        update.set(User::column<"department_id">().set_null_if_empty(*changes.departmentId));
    }
    if (changes.revokesSessions()) {
        update.set(User::column<"token_version">().increment());
    }
    update.set(User::column<"updated_at">().set_now()).where(sql::activeId<User>(id));
    if ((co_await update.execute()).affected_rows() != 1) {
        co_return service::common::err(12001, "用户不存在", 404);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<void>> deleteAccount(ruvia::db_transaction& tx, std::string_view id) {
    auto update = tx.repository<User>().update_builder();
    update.set(User::column<"token_version">().increment()).set(User::column<"deleted_at">().set_now()).set(User::column<"updated_at">().set_now()).where(sql::activeId<User>(id));
    if ((co_await update.execute()).affected_rows() != 1) {
        co_return service::common::err(12001, "用户不存在", 404);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<void> replaceRoles(
    ruvia::db_transaction& tx,
    std::string_view userId,
    const ruvia::model_array<ruvia::model_string>& roleIds,
    service::common::UuidV7State& uuidState
) {
    const auto memberships = tx.repository<Membership>();
    (void)co_await memberships.delete_by(Membership::column<"user_id">() == userId);

    constexpr std::size_t batchSize = 1024;
    std::vector<Membership> bindings;
    bindings.reserve((std::min)(batchSize, roleIds.size()));
    auto remaining = roleIds.items();
    while (!remaining.empty()) {
        const auto batch = remaining.first((std::min)(batchSize, remaining.size()));
        bindings.clear();
        for (const auto& roleId : batch) {
            bindings.emplace_back()
                .set<"id">(service::infra::nextUuidV7(uuidState))
                .set<"user_id">(userId)
                .set<"role_id">(roleId.view());
        }
        (void)co_await memberships.upsert(std::span<const Membership>{ bindings }, ruvia::db_do_nothing{});
        remaining = remaining.subspan(batch.size());
    }
}

} // namespace service::identity
