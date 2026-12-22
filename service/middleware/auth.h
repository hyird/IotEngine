#pragma once

#include <chrono>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/controller.h>
#include <ruvia/jwt.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"

namespace service::middleware {

enum class AccessTokenState { valid,
                              expired,
                              invalid };

struct AccessTokenCheck {
    AccessTokenState state = AccessTokenState::invalid;
    std::string userId;
    std::optional<std::chrono::system_clock::time_point> expiresAt{};
    std::string sessionId{};
    std::int64_t tokenVersion{ 0 };
    std::uint64_t authEpoch{ 0 };
};

struct AuthenticatedUser {
    std::string userId;
    std::optional<std::chrono::system_clock::time_point> expiresAt{};
    std::string sessionId{};
    std::int64_t tokenVersion{ 0 };
    std::uint64_t authEpoch{ 0 };
};

// 认证与权限能力由应用入口按 Worker 注入，middleware 不依赖业务模块。
// 任一能力未装配时拒绝请求。
struct AuthPort final {
    // 过期返回 expired；签名、类型、载荷或密钥配置无效返回 invalid。
    AccessTokenCheck (*verifyAccessToken)(ruvia::context&, std::string_view token) = nullptr;
    // 无权限时以 403「无权限」失败。
    ruvia::task<void> (*requirePermission)(RequestContext&, std::string_view userId, std::string_view permission) = nullptr;
    // X-SSE-User 订阅的当前用户快照（统一响应 JSON）。
    ruvia::task<std::string> (*currentUserSnapshot)(RequestContext&) = nullptr;
    // 每次请求复核会话与 token_version，未装配时拒绝请求。
    ruvia::task<void> (*verifySession)(ruvia::context&, AccessTokenCheck&) = nullptr;
    // 同步检查当前 Worker 是否已收到该用户/会话撤销广播。
    bool (*isRevoked)(ruvia::context&, const AuthenticatedUser&) = nullptr;
    // 升级后每次调试操作仍在原 Worker 复核令牌和会话。
    AccessTokenCheck (*verifyUpgradedAccessToken)(ruvia::upgraded_context&, std::string_view token) = nullptr;
    ruvia::task<void> (*verifyUpgradedSession)(ruvia::upgraded_context&, AccessTokenCheck&) = nullptr;
};

template <typename Context>
const AuthPort& authPort(Context& c) {
    const auto& port = c.template worker_state<AuthPort>();
    if (!port.verifyAccessToken || !port.requirePermission || !port.currentUserSnapshot || !port.verifySession || !port.isRevoked) {
        service::common::fail(service::common::kServerErrorCode, "认证能力未装配", 500);
    }
    return port;
}

inline std::string_view authorizationHeader(const ruvia::context& c) {
    const auto header = c.request().unique_header("Authorization");
    if (header.status_ == ruvia::unique_lookup_status::repeated) {
        service::common::fail(service::common::kTokenInvalidErrorCode, "Authorization 请求头重复", 401);
    }
    return header.value_;
}

inline AuthenticatedUser verifyAuth(ruvia::context& c) {
    const auto token = ruvia::extract_bearer_token(authorizationHeader(c));
    if (!token) {
        service::common::fail(service::common::kUnauthorizedErrorCode, "未登录", 401);
    }
    auto check = authPort(c).verifyAccessToken(c, *token);
    switch (check.state) {
        case AccessTokenState::valid: {
            AuthenticatedUser user{
                std::move(check.userId),
                check.expiresAt,
                std::move(check.sessionId),
                check.tokenVersion,
            };
            const auto& port = authPort(c);
            if (port.isRevoked(c, user)) {
                service::common::fail(service::common::kTokenInvalidErrorCode, "Token 已失效", 401);
            }
            return user;
        }
        case AccessTokenState::expired:
            service::common::fail(service::common::kTokenExpiredErrorCode, "Token 已过期", 401);
        case AccessTokenState::invalid:
            break;
    }
    service::common::fail(service::common::kTokenInvalidErrorCode, "Token 无效", 401);
}

inline AuthenticatedUser requireAuth(ruvia::context& c) {
    const auto* cached = c.state().try_get<AuthenticatedUser>();
    if (!cached || (!cached->expiresAt && cached->userId.empty())) {
        return verifyAuth(c);
    }
    if (cached->expiresAt && std::chrono::system_clock::now() >= *cached->expiresAt) {
        service::common::fail(service::common::kTokenExpiredErrorCode, "Token 已过期", 401);
    }
    const auto& port = authPort(c);
    if (port.isRevoked(c, *cached)) {
        service::common::fail(service::common::kTokenInvalidErrorCode, "Token 已失效", 401);
    }
    return *cached;
}

class AuthMiddleware final {
  public:
    ruvia::task<void> invoke(ruvia::context& c, ruvia::next& next) {
        auto user = verifyAuth(c);
        const auto& port = authPort(c);
        AccessTokenCheck check{
            AccessTokenState::valid,
            user.userId,
            user.expiresAt,
            user.sessionId,
            user.tokenVersion,
            0,
        };
        co_await port.verifySession(c, check);
        user.authEpoch = check.authEpoch;
        const auto userBinding = c.state().bind(user);
        const AuthenticatedUserSnapshot snapshot{
            c.request().header("X-SSE-User").value_or("") == "1" ? port.currentUserSnapshot : nullptr
        };
        const auto binding = c.state().bind(snapshot);
        co_await next();
    }
};

} // namespace service::middleware
