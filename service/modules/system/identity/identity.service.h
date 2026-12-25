#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/types/uuid.h"
#include "service/modules/system/identity/identity.types.h"

namespace service::identity {

ruvia::task<bool> bootstrapInitialAdmin(ruvia::db_executor database, const std::string& password);
ruvia::task<std::optional<LoginCredentials>> loginCredentials(ruvia::db_executor database, std::string_view username);
ruvia::task<std::optional<Account>> account(ruvia::db_executor database, std::string_view userId);
ruvia::task<service::common::Result<Account>> lockAccount(ruvia::db_transaction& tx, std::string_view userId);
ruvia::task<std::optional<Account>> lockSessionOwner(ruvia::db_transaction& tx, std::string_view userId, std::int64_t tokenVersion);
ruvia::task<bool> userExists(ruvia::db_executor database, std::string_view userId);
ruvia::task<bool> enabledUserExists(ruvia::db_transaction& tx, std::string_view userId);
ruvia::task<bool> hasRoleMembers(ruvia::db_transaction& tx, std::string_view roleId);

// 嵌入调用方的同一条查询；只投影授权、成员关系或显示名所需的列。
ruvia::db_query sessionOwnerQuery(std::string_view userId, std::int64_t tokenVersion);
ruvia::db_query membershipsQuery(bool enabledUsersOnly);
ruvia::db_query userNamesQuery(bool includeDeleted);
ruvia::db_query shareUsersQuery(const ruvia::db_query& owner);

ruvia::task<UserPage> userPage(ruvia::db_executor database, std::int64_t limit, std::int64_t offset, std::optional<std::string_view> keyword, std::optional<std::string_view> status, const ruvia::db_query& departmentNames);
ruvia::task<ruvia::model_boxed_array<UserOptionDto>> enabledUsers(ruvia::db_executor database, std::optional<std::string_view> keyword, std::int64_t limit);
ruvia::task<service::common::Result<void>> createAccount(ruvia::db_transaction& tx, std::string_view id, const NewAccount& account);
ruvia::task<service::common::Result<void>> updateAccount(ruvia::db_transaction& tx, std::string_view id, const AccountChanges& changes);
ruvia::task<service::common::Result<void>> deleteAccount(ruvia::db_transaction& tx, std::string_view id);
ruvia::task<void> replaceRoles(ruvia::db_transaction& tx, std::string_view userId, const ruvia::model_array<ruvia::model_string>& roleIds, service::common::UuidV7State& uuidState);

} // namespace service::identity
