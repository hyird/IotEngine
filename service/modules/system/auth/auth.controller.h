#pragma once

#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/controller.h>
#include <ruvia/db_installer.h>
#include <ruvia/model_binding.h>
#include <ruvia/model_json.h>

#include "service/common/http/http.h"
#include "service/middleware/auth.h"
#include "service/middleware/request_context.h"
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
    static ruvia::task<service::common::Result<void>> verifySession(Context& c, service::middleware::AccessTokenCheck& check) {
        return AuthService::verifyActiveSession(ruvia::db(c), AuthService::sessionCache(c), check);
    }

    static bool isRevoked(ruvia::context& c, const service::middleware::AuthenticatedUser& user) {
        if (const auto cache = AuthService::sessionCache(c)) {
            return AuthService::isCachedSessionRevoked(*cache, user);
        }
        return false;
    }

    static ruvia::task<service::common::Result<std::string>> currentUserSnapshot(service::middleware::RequestContext& request) {
        auto user = co_await AuthService::current(db(request), request.userId);
        if (!user) {
            co_return service::common::err(std::move(user.error()));
        }
        co_return ruvia::to_json(service::common::ok<CurrentUserResponse>(std::move(*user)));
    }

    static std::string resolveClientIpSafe(const ruvia::context& c) {
        try {
            return service::common::clientIp(c);
        } catch (const std::logic_error&) {
            return "127.0.0.1";
        }
    }

    static std::string trimmedHeader(const ruvia::context& c, std::string_view name) {
        const auto value = c.request().header(name).value_or("");
        constexpr std::size_t kMaxLength = 512;
        return std::string(value.substr(0, kMaxLength));
    }

    ruvia::task<ruvia::http_response> login(ruvia::buffered_context& c, const LoginBody& body) {
        service::middleware::RequestContext request(c, {});
        const auto ip = resolveClientIpSafe(c);
        const auto userAgent = trimmedHeader(c, "User-Agent");
        co_return service::common::respondOk<LoginResponse>(c, co_await AuthService::login(request, body, ip, userAgent));
    }

    ruvia::task<ruvia::http_response> refresh(ruvia::buffered_context& c, const RefreshBody& body) {
        service::middleware::RequestContext request(c, {});
        const auto ip = resolveClientIpSafe(c);
        co_return service::common::respondOk<LoginResponse>(c, co_await AuthService::refresh(request, body, ip));
    }

    ruvia::task<ruvia::http_response> logout(ruvia::buffered_context& c) {
        const auto authorization = service::middleware::authorizationHeader(c);
        if (!authorization) {
            co_return service::common::errorResponse(c, authorization.error());
        }
        service::middleware::RequestContext request(c, {});
        co_return service::common::respondOperation(c, co_await AuthService::logout(request, *authorization), "退出成功");
    }

    ruvia::task<ruvia::http_response> me(ruvia::buffered_context& c) {
        const auto& principal = service::middleware::requireAuth(c);
        co_return service::common::respondOk<CurrentUserResponse>(c, co_await AuthService::current(ruvia::db(c), principal.userId));
    }

    ruvia::task<ruvia::http_response> listGrants(ruvia::buffered_context& c, const ResourceGrantQuery& query) {
        const auto& principal = service::middleware::requireAuth(c);
        co_return service::common::respondOk<ResourceGrantListResponse>(
            c,
            co_await ResourceAcl::listGrants(ruvia::db(c), principal.userId, query.get<"resourceType">().view(), query.get<"resourceId">().view())
        );
    }

    ruvia::task<ruvia::http_response> upsertGrant(ruvia::buffered_context& c, const UpsertResourceGrantBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await ResourceAcl::upsertGrant(request, body), "授权更新成功");
    }

    ruvia::task<ruvia::http_response> revokeGrant(ruvia::buffered_context& c, const RevokeResourceGrantBody& body) {
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        co_return service::common::respondOperation(c, co_await ResourceAcl::revokeGrant(request, body), "授权已撤销");
    }
};

} // namespace service::auth
