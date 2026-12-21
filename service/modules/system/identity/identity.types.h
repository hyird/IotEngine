#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/model_schema.h>

namespace service::identity {

RUVIA_MODEL(RoleOptionDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(code, ruvia::model_string));

RUVIA_MODEL(UserOptionDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string), RUVIA_OPTIONAL_FIELD(nickname, ruvia::model_string, RUVIA_OMIT_EMPTY));

RUVIA_MODEL(UserItemDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string), RUVIA_OPTIONAL_FIELD(nickname, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(phone, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(email, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("department_id", departmentId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("department_name", departmentName, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(roles, ruvia::model_boxed_array<RoleOptionDto>), RUVIA_OPTIONAL_FIELD_NAME("created_at", createdAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("updated_at", updatedAt, ruvia::model_string));

struct UserPage final {
    ruvia::model_boxed_array<UserItemDto> users;
    std::int64_t total{};
};

struct Account final {
    std::string id;
    std::string username;
    std::string nickname;
    std::string status;
    std::int64_t tokenVersion{};
};

struct LoginCredentials final {
    std::string id;
    std::string passwordHash;
    std::int64_t tokenVersion{};
    bool enabled{};
};

struct NewAccount final {
    std::string_view username;
    std::string_view passwordHash;
    std::string_view nickname;
    std::string_view phone;
    std::string_view email;
    std::string_view status;
    std::string_view departmentId;
};

// 未提供的字段保留原值；空的 departmentId 清除归属。
struct AccountChanges final {
    std::optional<std::optional<std::string_view>> nickname;
    std::optional<std::optional<std::string_view>> phone;
    std::optional<std::optional<std::string_view>> email;
    std::optional<std::string_view> status;
    std::optional<std::string> passwordHash;
    std::optional<std::string_view> departmentId;

    bool revokesSessions() const {
        return passwordHash || (status && *status != "enabled");
    }
};

} // namespace service::identity
