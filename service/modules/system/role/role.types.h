#pragma once
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/entity_interop.h>
#include <ruvia/model_json.h>
#include <ruvia/model_schema.h>

#include "service/common/http/http.h"
#include "service/entities/identity.entity.h"
#include "service/modules/system/identity/identity.types.h"

namespace service::role {

inline constexpr auto kDefaultPage = RUVIA_DEFAULT(1){};
inline constexpr auto kDefaultPageSize = RUVIA_DEFAULT(10){};

inline constexpr std::string_view kSuperAdminRoleCode{ "superadmin" };

inline service::common::Result<ruvia::model_array<ruvia::model_string>> parsePermissions(std::string_view json) {
    auto parsed = ruvia::parse_json<ruvia::model_array<ruvia::model_string>>(json);
    if (!parsed.has_value()) {
        return service::common::err(service::common::kPermissionDeniedErrorCode, "角色权限数据无效", 403);
    }
    for (const auto& permission : parsed.value()) {
        const auto value = permission.view();
        if (value.empty() || value.size() > 128 || value.find(',') != std::string_view::npos) {
            return service::common::err(service::common::kPermissionDeniedErrorCode, "角色权限数据无效", 403);
        }
    }
    return std::move(parsed).value();
}

// 校验权限编码并编码为 sys_role.permissions 的 JSON 数组；缺失时为空数组。
inline service::common::Result<std::string> permissionsJson(const std::optional<ruvia::model_array<ruvia::model_string>>& permissions) {
    if (!permissions) {
        return ruvia::to_json(ruvia::model_array<ruvia::model_string>{});
    }
    for (const auto& permission : *permissions) {
        const auto value = permission.view();
        if (value.empty() || value.size() > 128) {
            return service::common::err(13005, "权限编码不能为空且不能超过 128 个字符", 400);
        }
        if (value.find(',') != std::string_view::npos) {
            return service::common::err(13005, "权限编码不能包含逗号", 400);
        }
    }
    return ruvia::to_json(*permissions);
}

// permissions 是 JSONB 文本列，不能与权限数组做同名标量映射。
RUVIA_MODEL(CreateRoleBody, RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(2, "角色名称长度需在 2 - 128 之间"), RUVIA_MAX_BYTES(128, "角色名称长度需在 2 - 128 之间")), RUVIA_REQUIRED_FIELD(code, ruvia::model_string, RUVIA_MIN_BYTES(2, "角色编码长度需在 2 - 64 之间"), RUVIA_MAX_BYTES(64, "角色编码长度需在 2 - 64 之间")), RUVIA_OPTIONAL_FIELD(description, ruvia::model_string, RUVIA_MAX_BYTES(500, "角色描述不能超过 500 个字符")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD_NAME("permissions", permissionCodes, ruvia::model_array<ruvia::model_string>));

RUVIA_MODEL(UpdateRoleBody, RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(2, "角色名称长度需在 2 - 128 之间"), RUVIA_MAX_BYTES(128, "角色名称长度需在 2 - 128 之间")), RUVIA_OPTIONAL_FIELD(code, ruvia::model_string, RUVIA_MIN_BYTES(2, "角色编码长度需在 2 - 64 之间"), RUVIA_MAX_BYTES(64, "角色编码长度需在 2 - 64 之间")), RUVIA_OPTIONAL_FIELD(description, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(500, "角色描述不能超过 500 个字符")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD_NAME("permissions", permissionCodes, ruvia::model_array<ruvia::model_string>));

RUVIA_MODEL(RoleListQuery, RUVIA_OPTIONAL_FIELD(page, std::int64_t, decltype(kDefaultPage), RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t, decltype(kDefaultPageSize), RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(keyword, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")));

RUVIA_MODEL(RoleIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("id 必须是 UUID")));

RUVIA_MODEL(RoleItemDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(code, ruvia::model_string), RUVIA_OPTIONAL_FIELD(description, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("permissions", permissionCodes, ruvia::model_array<ruvia::model_string>), RUVIA_OPTIONAL_FIELD(created_at, ruvia::model_string), RUVIA_OPTIONAL_FIELD(updated_at, ruvia::model_string));

RUVIA_MODEL(RolePageDataDto, RUVIA_OPTIONAL_FIELD(list, ruvia::model_boxed_array<RoleItemDto>), RUVIA_OPTIONAL_FIELD(total, std::int64_t), RUVIA_OPTIONAL_FIELD(page, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("totalPages", totalPages, std::int64_t));

RUVIA_MODEL(RolePageResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, RolePageDataDto));

using RoleOptionView = identity::RoleOption<ruvia::model_string_view>;
using RoleOptions = ruvia::entity_projection<RoleOptionView, ruvia::entity_rows<service::entities::RoleEntity>>;

RUVIA_MODEL(RoleOptionsResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, RoleOptions));

} // namespace service::role
