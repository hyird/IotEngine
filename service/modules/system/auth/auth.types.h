#pragma once
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

#include <ruvia/model_containers.h>
#include <ruvia/model_schema.h>

#include "service/modules/system/identity/identity.types.h"

namespace service::auth {

struct JwtPayload {
    std::string userId;
    std::string username;
    std::optional<std::chrono::system_clock::time_point> expiresAt{};
    std::string sessionId{};
    std::int64_t tokenVersion{ 0 };
};

// ver 必须是十进制字符串，不接受 JSON 数值。
RUVIA_MODEL(
    JwtClaims,
    RUVIA_REQUIRED_FIELD(user_id, ruvia::model_string, RUVIA_UUID("用户 ID 必须是 UUID")),
    RUVIA_REQUIRED_FIELD(username, ruvia::model_string, RUVIA_MIN_BYTES(1, "用户名不能为空")),
    RUVIA_REQUIRED_FIELD(token_type, ruvia::model_string),
    RUVIA_REQUIRED_FIELD(sid, ruvia::model_string, RUVIA_UUID("会话 ID 必须是 UUID")),
    RUVIA_REQUIRED_FIELD(ver, ruvia::model_string)
);

RUVIA_MODEL(LoginBody, RUVIA_REQUIRED_FIELD(username, ruvia::model_string, RUVIA_MIN_BYTES(1, "用户名不能为空")), RUVIA_REQUIRED_FIELD(password, ruvia::model_string, RUVIA_MIN_BYTES(1, "密码不能为空")));

RUVIA_MODEL(RefreshBody, RUVIA_REQUIRED_FIELD_NAME("refresh_token", refreshToken, ruvia::model_string, RUVIA_MIN_BYTES(1, "刷新令牌不能为空")));

RUVIA_MODEL(AuthUserInfoDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(username, ruvia::model_string), RUVIA_OPTIONAL_FIELD(nickname, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD(roles, ruvia::model_array<service::identity::RoleOptionDto>), RUVIA_OPTIONAL_FIELD(permissions, ruvia::model_array<ruvia::model_string>));

RUVIA_MODEL(LoginResultDto, RUVIA_OPTIONAL_FIELD(token, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("refresh_token", refreshToken, ruvia::model_string), RUVIA_OPTIONAL_FIELD(user, AuthUserInfoDto));

RUVIA_MODEL(LoginResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, LoginResultDto));

RUVIA_MODEL(CurrentUserResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, AuthUserInfoDto));

RUVIA_MODEL(
    ResourceGrantItemDto,
    RUVIA_OPTIONAL_FIELD(id, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(subject_type, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(subject_id, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(resource_type, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(resource_id, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD_NAME("actions", actionList, ruvia::model_array<ruvia::model_string>),
    RUVIA_OPTIONAL_FIELD(created_by, ruvia::model_string, RUVIA_OMIT_EMPTY),
    RUVIA_OPTIONAL_FIELD(created_at, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(updated_at, ruvia::model_string)
);

RUVIA_MODEL(
    ResourceGrantQuery,
    RUVIA_REQUIRED_FIELD_NAME("resource_type", resourceType, ruvia::model_string, RUVIA_MIN_BYTES(1, "资源类型不能为空")),
    RUVIA_REQUIRED_FIELD_NAME("resource_id", resourceId, ruvia::model_string, RUVIA_MIN_BYTES(1, "资源 ID 不能为空"), RUVIA_MAX_BYTES(128, "资源 ID 过长"))
);

RUVIA_MODEL(
    UpsertResourceGrantBody,
    RUVIA_REQUIRED_FIELD_NAME("subject_type", subjectType, ruvia::model_string, RUVIA_ONE_OF("授权主体类型仅支持 user 或 dept", "user", "dept")),
    RUVIA_REQUIRED_FIELD_NAME("subject_id", subjectId, ruvia::model_string, RUVIA_UUID("主体 ID 必须是 UUID")),
    RUVIA_REQUIRED_FIELD_NAME("resource_type", resourceType, ruvia::model_string, RUVIA_MIN_BYTES(1, "资源类型不能为空")),
    RUVIA_REQUIRED_FIELD_NAME("resource_id", resourceId, ruvia::model_string, RUVIA_MIN_BYTES(1, "资源 ID 不能为空")),
    RUVIA_REQUIRED_FIELD(actions, ruvia::model_array<ruvia::model_string>)
);

RUVIA_MODEL(
    RevokeResourceGrantBody,
    RUVIA_REQUIRED_FIELD_NAME("subject_type", subjectType, ruvia::model_string, RUVIA_ONE_OF("授权主体类型仅支持 user 或 dept", "user", "dept")),
    RUVIA_REQUIRED_FIELD_NAME("subject_id", subjectId, ruvia::model_string, RUVIA_UUID("主体 ID 必须是 UUID")),
    RUVIA_REQUIRED_FIELD_NAME("resource_type", resourceType, ruvia::model_string, RUVIA_MIN_BYTES(1, "资源类型不能为空")),
    RUVIA_REQUIRED_FIELD_NAME("resource_id", resourceId, ruvia::model_string, RUVIA_MIN_BYTES(1, "资源 ID 不能为空"))
);

RUVIA_MODEL(
    ResourceGrantListResponse,
    RUVIA_OPTIONAL_FIELD(code, std::int64_t),
    RUVIA_OPTIONAL_FIELD(message, ruvia::model_string),
    RUVIA_OPTIONAL_FIELD(data, ruvia::model_array<ResourceGrantItemDto>)
);

} // namespace service::auth
