#pragma once

#include <string>
#include <string_view>

#include <ruvia/controller.h>
#include <ruvia/model_binding.h>
#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/auth/auth.types.h"

namespace service::auth {

class AuthController final {
  public:
    RUVIA_CONTROLLER_GROUP("/v1/auth")
    RUVIA_ROUTES_BEGIN(AuthController)
    RUVIA_POST("/login", login, ruvia::json_body<LoginBody>);
    RUVIA_POST("/refresh", refresh, ruvia::json_body<RefreshBody>);
    RUVIA_POST("/logout", logout);
    RUVIA_GET("/me", me, service::middleware::AuthMiddleware);
    RUVIA_GET("/grants", listGrants, service::middleware::AuthMiddleware, ruvia::query_model<ResourceGrantQuery>);
    RUVIA_PUT("/grants", upsertGrant, service::middleware::AuthMiddleware, ruvia::json_body<UpsertResourceGrantBody>);
    RUVIA_DELETE("/grants", revokeGrant, service::middleware::AuthMiddleware, ruvia::json_body<RevokeResourceGrantBody>);
    RUVIA_ROUTES_END

  public:
    // 由应用入口注入 service::middleware::AuthPort。
    static service::middleware::AuthPort port() {
        return service::middleware::AuthPort{
            .verifyAccessToken = &verifyAccessToken<ruvia::context>,
            .requirePermission = &AuthService::requirePermission,
            .currentUserSnapshot = &currentUserSnapshot,
            .verifySession = &verifySession<ruvia::context>,
            .isRevoked = &isRevoked,
            .verifyUpgradedAccessToken = &verifyAccessToken<ruvia::upgraded_context>,
            .verifyUpgradedSession = &verifySession<ruvia::upgraded_context>,
        };
    }

  private:
    template <typename Context>
    static service::middleware::AccessTokenCheck verifyAccessToken(Context& c, std::string_view token) {
        try {
            auto payload = AuthTokenService::verifyAccessToken(c, token);
            return {
                service::middleware::AccessTokenState::valid,
                std::move(payload.userId),
                payload.expiresAt ? std::optional(*payload.expiresAt + std::chrono::seconds(15)) : std::nullopt,
                std::move(payload.sessionId),
                payload.tokenVersion,
                0,
            };
        } catch (const JwtExpiredError&) {
            return { service::middleware::AccessTokenState::expired, {} };
        } catch (const JwtInvalidError&) {
            return { service::middleware::AccessTokenState::invalid, {} };
        }
    }

    template <typename Context>
    static ruvia::task<void> verifySession(Context& c, service::middleware::AccessTokenCheck& check) {
        return AuthService::verifyActiveSession(c, check);
    }

    static bool isRevoked(ruvia::context& c, const service::middleware::AuthenticatedUser& user) {
        return AuthService::isCachedSessionRevoked(c, user);
    }

    static ruvia::task<std::string> currentUserSnapshot(service::middleware::RequestContext& request) {
        const auto response = service::common::ok<CurrentUserResponse>(co_await AuthService::current(request, request.userId));
        co_return ruvia::to_json(response);
    }

    ruvia::task<ruvia::http_response> login(ruvia::buffered_context& c, const LoginBody& body) {
        co_return c.json(service::common::ok<LoginResponse>(co_await AuthService::login(c, body)));
    }

    ruvia::task<ruvia::http_response> refresh(ruvia::buffered_context& c, const RefreshBody& body) {
        co_return c.json(service::common::ok<LoginResponse>(co_await AuthService::refresh(c, body)));
    }

    ruvia::task<ruvia::http_response> logout(ruvia::buffered_context& c) {
        co_await AuthService::logout(c);
        co_return c.json(service::common::operation("退出成功"));
    }

    ruvia::task<ruvia::http_response> me(ruvia::buffered_context& c) {
        const auto principal = service::middleware::requireAuth(c);
        co_return c.json(service::common::ok<CurrentUserResponse>(co_await AuthService::current(c, principal.userId)));
    }

    ruvia::task<ruvia::http_response> listGrants(ruvia::buffered_context& c, const ResourceGrantQuery& query) {
        const auto principal = service::middleware::requireAuth(c);
        co_return c.json(service::common::ok<ResourceGrantListResponse>(co_await ResourceAcl::listGrants(c, principal.userId, query.get<"resourceType">().view(), query.get<"resourceId">().view())));
    }

    ruvia::task<ruvia::http_response> upsertGrant(ruvia::buffered_context& c, const UpsertResourceGrantBody& body) {
        const auto principal = service::middleware::requireAuth(c);
        co_await ResourceAcl::upsertGrant(c, principal.userId, body);
        co_return c.json(service::common::operation("授权更新成功"));
    }

    ruvia::task<ruvia::http_response> revokeGrant(ruvia::buffered_context& c, const RevokeResourceGrantBody& body) {
        const auto principal = service::middleware::requireAuth(c);
        co_await ResourceAcl::revokeGrant(c, principal.userId, body);
        co_return c.json(service::common::operation("授权已撤销"));
    }
};

} // namespace service::auth
