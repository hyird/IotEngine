#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/entity_interop.h>
#include <ruvia/model_containers.h>
#include <ruvia/model_schema.h>

#include "service/entities/identity.entity.h"

namespace service::identity {

template <typename Text>
RUVIA_TEMPLATE_MODEL(RoleOption, RoleOption<Text>, RUVIA_OPTIONAL_FIELD(id, Text), RUVIA_OPTIONAL_FIELD(name, Text), RUVIA_OPTIONAL_FIELD(code, Text));

using RoleOptionDto = RoleOption<ruvia::model_string>;

RUVIA_MODEL(UserOptionDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string_view), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string_view), RUVIA_OPTIONAL_FIELD(nickname, ruvia::model_string_view, RUVIA_OMIT_EMPTY));

using UserOptions = ruvia::entity_projection<UserOptionDto, ruvia::entity_rows<service::entities::UserEntity>>;

RUVIA_MODEL(UserItemDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string), RUVIA_OPTIONAL_FIELD(nickname, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(phone, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(email, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(department_id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(department_name, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(roles, ruvia::model_boxed_array<RoleOptionDto>), RUVIA_OPTIONAL_FIELD(created_at, ruvia::model_string), RUVIA_OPTIONAL_FIELD(updated_at, ruvia::model_string));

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
