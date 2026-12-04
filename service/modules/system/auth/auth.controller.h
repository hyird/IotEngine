#pragma once

#include <ruvia/model_binding.h>
#include <ruvia/controller.h>
#include <ruvia/model_json.h>
#include <string>
#include <string_view>

#include "service/common/http.h"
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
    RUVIA_ROUTES_END

  public:
    // 由应用入口注入 service::middleware::AuthPort。
    static service::middleware::AuthPort port() {
        return service::middleware::AuthPort{
            &verifyAccessToken,
            &AuthService::requirePermission<service::middleware::RequestContext>,
            &currentUserSnapshot,
        };
    }

  private:
    static service::middleware::AccessTokenCheck verifyAccessToken(ruvia::context& c, std::string_view token) {
        try {
            auto payload = AuthTokenService::verifyAccessToken(c, token);
            return {
                service::middleware::AccessTokenState::valid,
                std::move(payload.userId),
                payload.expiresAt ? std::optional(*payload.expiresAt + std::chrono::seconds(15)) : std::nullopt,
            };
        } catch (const JwtExpiredError&) {
            return { service::middleware::AccessTokenState::expired, {} };
        } catch (...) {
            return { service::middleware::AccessTokenState::invalid, {} };
        }
    }

    static ruvia::task<std::string> currentUserSnapshot(service::middleware::RequestContext& request) {
        const auto response = service::common::ok<CurrentUserResponse>(co_await AuthService::instance().current(request, request.userId));
        co_return ruvia::to_json(response);
    }

    ruvia::task<ruvia::http_response> login(ruvia::context& c, const LoginBody& body) {
        co_return c.json(service::common::ok<LoginResponse>(co_await AuthService::instance().login(c, body)));
    }

    ruvia::task<ruvia::http_response> refresh(ruvia::context& c, const RefreshBody& body) {
        co_return c.json(service::common::ok<LoginResponse>(co_await AuthService::instance().refresh(c, body)));
    }

    ruvia::task<ruvia::http_response> logout(ruvia::context& c) {
        co_return c.json(service::common::operation("退出成功"));
    }

    ruvia::task<ruvia::http_response> me(ruvia::context& c) {
        const auto principal = service::middleware::requireAuth(c);
        co_return c.json(service::common::ok<CurrentUserResponse>(co_await AuthService::instance().current(c, principal.userId)));
    }
};

} // namespace service::auth
