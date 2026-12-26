#pragma once

#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/system/role/role.types.h"

namespace service::role {

struct Authority final {
    bool superadmin{};
    std::set<std::string, std::less<>> permissions;
    std::string departmentId;
    std::string departmentPath;
    std::string enabledDepartmentPath;

    [[nodiscard]] bool allows(std::string_view permission) const {
        return superadmin || permissions.contains("*") || permissions.contains(permission);
    }
};

class RoleService final {
  public:
    enum class Scope { Active,
                       ManagementTarget,
                       Resource,
                       Device };
    static ruvia::task<service::common::Result<Authority>> authority(ruvia::db_executor database, std::string_view userId, Scope scope = Scope::Active, ruvia::model_array<identity::RoleOptionDto>* roles = nullptr);
    static ruvia::task<service::common::Result<Authority>> authority(ruvia::db_transaction& tx, std::string_view userId, Scope scope = Scope::Active, ruvia::model_array<identity::RoleOptionDto>* roles = nullptr);
    static ruvia::task<service::common::Result<Authority>> assignedAuthority(ruvia::db_transaction& tx, const ruvia::model_array<ruvia::model_string>& roleIds);
    static ruvia::task<void> fillAssignments(ruvia::db_executor database, ruvia::model_boxed_array<identity::UserItemDto>& users);

    static ruvia::task<service::common::Result<RolePageDataDto>> list(
        ruvia::db_executor database,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> keyword,
        std::optional<std::string_view> status
    );

    static ruvia::task<ruvia::model_boxed_array<identity::RoleOptionDto>> options(ruvia::db_executor database);

    static ruvia::task<service::common::Result<void>> create(service::middleware::RequestContext& c, const CreateRoleBody& body);

    static ruvia::task<service::common::Result<void>> update(service::middleware::RequestContext& c, std::string_view id, const UpdateRoleBody& body);

    static ruvia::task<service::common::Result<void>> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::role
