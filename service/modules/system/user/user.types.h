#pragma once
#include <cstdint>
#include <string_view>

#include <ruvia/model_schema.h>

#include "service/common/uuid.h"
#include "service/modules/system/role/role.types.h"

namespace service::user {

inline constexpr auto kDefaultPage = RUVIA_DEFAULT(1){};
inline constexpr auto kDefaultPageSize = RUVIA_DEFAULT(10){};

inline bool isPhoneNumber(const ruvia::model_string& value) {
    const auto text = value.view();
    if (text.empty()) {
        return true;
    }
    if (text.size() < 7 || text.size() > 20) {
        return false;
    }
    for (const char ch : text) {
        if ((ch < '0' || ch > '9') && ch != '+' && ch != '-' && ch != ' ') {
            return false;
        }
    }
    return true;
}

RUVIA_MODEL(CreateUserBody, RUVIA_REQUIRED_FIELD(username, ruvia::model_string, RUVIA_MIN_BYTES(2, "用户名长度需在 2 - 50 之间"), RUVIA_MAX_BYTES(50, "用户名长度需在 2 - 50 之间")), RUVIA_REQUIRED_FIELD(password, ruvia::model_string, RUVIA_MIN_BYTES(6, "密码长度需在 6 - 100 之间"), RUVIA_MAX_BYTES(100, "密码长度需在 6 - 100 之间")), RUVIA_OPTIONAL_FIELD(nickname, ruvia::model_string, RUVIA_MAX_BYTES(100, "昵称不能超过 100 个字符")), RUVIA_OPTIONAL_FIELD(phone, ruvia::model_string, RUVIA_CUSTOM(isPhoneNumber, "手机号格式不正确")), RUVIA_OPTIONAL_FIELD(email, ruvia::model_string, RUVIA_EMAIL("邮箱格式不正确"), RUVIA_MAX_BYTES(100, "邮箱不能超过 100 个字符")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD_NAME("department_id", departmentId, ruvia::model_string, RUVIA_CUSTOM(service::common::isOptionalUuidField, "部门 ID 必须是 UUID")), RUVIA_REQUIRED_FIELD_NAME("role_ids", roleIds, ruvia::model_array<ruvia::model_string>, RUVIA_MIN(1, "至少选择一个角色")));

RUVIA_MODEL(UpdateUserBody, RUVIA_OPTIONAL_FIELD(nickname, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(100, "昵称不能超过 100 个字符")), RUVIA_OPTIONAL_FIELD(phone, ruvia::model_string, RUVIA_NULLABLE, RUVIA_CUSTOM(isPhoneNumber, "手机号格式不正确")), RUVIA_OPTIONAL_FIELD(email, ruvia::model_string, RUVIA_NULLABLE, RUVIA_EMAIL("邮箱格式不正确"), RUVIA_MAX_BYTES(100, "邮箱不能超过 100 个字符")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD(password, ruvia::model_string, RUVIA_MIN_BYTES(6, "密码长度需在 6 - 100 之间"), RUVIA_MAX_BYTES(100, "密码长度需在 6 - 100 之间")), RUVIA_OPTIONAL_FIELD_NAME("department_id", departmentId, ruvia::model_string, RUVIA_NULLABLE, RUVIA_CUSTOM(service::common::isOptionalUuidField, "部门 ID 必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("role_ids", roleIds, ruvia::model_array<ruvia::model_string>, RUVIA_MIN(1, "至少选择一个角色")));

RUVIA_MODEL(UserListQuery, RUVIA_OPTIONAL_FIELD(page, std::int64_t, decltype(kDefaultPage), RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t, decltype(kDefaultPageSize), RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(keyword, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")));

RUVIA_MODEL(UserOptionsQuery, RUVIA_OPTIONAL_FIELD(keyword, ruvia::model_string, RUVIA_MAX_BYTES(100, "搜索关键字过长")));

RUVIA_MODEL(UserIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("id 必须是 UUID")));

RUVIA_MODEL(UserOptionDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string), RUVIA_OPTIONAL_FIELD(nickname, ruvia::model_string, RUVIA_OMIT_EMPTY));

RUVIA_MODEL(UserItemDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string), RUVIA_OPTIONAL_FIELD(nickname, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(phone, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(email, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("department_id", departmentId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("department_name", departmentName, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(roles, ruvia::model_boxed_array<service::role::RoleOptionDto>), RUVIA_OPTIONAL_FIELD_NAME("created_at", createdAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("updated_at", updatedAt, ruvia::model_string));

RUVIA_MODEL(UserPageDataDto, RUVIA_OPTIONAL_FIELD(list, ruvia::model_boxed_array<UserItemDto>), RUVIA_OPTIONAL_FIELD(total, std::int64_t), RUVIA_OPTIONAL_FIELD(page, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("totalPages", totalPages, std::int64_t));

RUVIA_MODEL(UserPageResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, UserPageDataDto));

RUVIA_MODEL(UserOptionsResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, ruvia::model_boxed_array<UserOptionDto>));

} // namespace service::user
