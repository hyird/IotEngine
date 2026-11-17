#pragma once
#include <app.h>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <db_query.h>
#include <jwt.h>
#include <limits>
#include <redis_executor.h>
#include <string>
#include <string_view>
#include <vector>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/modules/system/auth/auth.entity.h"
#include "service/modules/system/auth/auth.error.h"
#include "service/modules/system/auth/auth.types.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/password.h"
#include "service/utils/redis.h"

namespace service::auth {

class AuthTokenService final {
  public:
    static std::string requiredSecret(const ruvia::env& env, std::string_view name) {
        const auto value = env.get(name);
        if (!value || value->size() < 32) {
            throw std::runtime_error(std::string(name) + " must contain at least 32 characters");
        }
        return std::string(*value);
    }

    static std::chrono::seconds duration(std::string_view value, std::chrono::seconds fallback) {
        if (value.empty()) {
            return fallback;
        }
        std::int64_t multiplier = 1;
        const char suffix = value.back();
        if (suffix == 'm') {
            multiplier = 60;
        } else if (suffix == 'h') {
            multiplier = 3600;
        } else if (suffix == 'd') {
            multiplier = 86400;
        }
        const bool hasSuffix = suffix == 's' || suffix == 'm' || suffix == 'h' || suffix == 'd';
        const auto number = hasSuffix ? value.substr(0, value.size() - 1) : value;
        std::int64_t amount = 0;
        const auto [end, error] =
            std::from_chars(number.data(), number.data() + number.size(), amount);
        if (number.empty() || error != std::errc{} || end != number.data() + number.size() ||
            amount <= 0 || amount > std::numeric_limits<std::int64_t>::max() / multiplier) {
            return fallback;
        }
        return std::chrono::seconds(amount * multiplier);
    }

    template <typename Context>
    static std::string sign(Context& c, const JwtPayload& payload, std::string_view secretName, std::string_view type, std::string_view durationName, std::chrono::seconds fallback) {
        const auto secret = requiredSecret(c.env(), secretName);
        ruvia::jwt_sign_options options;
        options.secret_ = secret;
        options.issuer_ = "iot-engine";
        options.audience_ = "iot-engine-web";
        options.subject_ = payload.userId;
        options.expires_in_ = duration(c.env().get(durationName).value_or(""), fallback);
        const std::array<ruvia::jwt_claim_view, 3> claims{ {
            { .name_ = "user_id", .value_ = payload.userId },
            { .name_ = "username", .value_ = payload.username },
            { .name_ = "token_type", .value_ = type },
        } };
        options.claims_ = claims;

        const auto token = ruvia::jwt_sign(options);
        return std::string(token.data(), token.size());
    }

    template <typename Context>
    static JwtPayload verify(Context& c, std::string_view token, std::string_view secretName, std::string_view expectedType) {
        try {
            const auto secret = requiredSecret(c.env(), secretName);
            ruvia::jwt_verify_options options;
            options.token_ = token;
            options.secret_ = secret;
            options.issuer_ = "iot-engine";
            options.audience_ = "iot-engine-web";
            options.leeway_ = std::chrono::seconds(15);

            const auto verified = ruvia::jwt_verify(options);
            if (!verified.has_value()) {
                if (verified.error() == ruvia::jwt_error_code::expired) {
                    throw JwtExpiredError("token expired");
                }
                throw JwtInvalidError("invalid token");
            }
            const auto& decoded = verified.value();
            const auto id = decoded.claim("user_id");
            const auto username = decoded.claim("username");
            const auto type = decoded.claim("token_type");
            if (!id || !username || !type || *type != expectedType) {
                throw JwtInvalidError("invalid token payload");
            }
            JwtPayload result;
            result.userId = std::string(*id);
            result.username = std::string(*username);
            if (!service::common::isUuid(result.userId) || result.username.empty()) {
                throw JwtInvalidError("invalid token payload");
            }
            return result;
        } catch (const JwtExpiredError&) {
            throw;
        } catch (const JwtInvalidError&) {
            throw;
        } catch (const std::exception& error) {
            throw JwtInvalidError(error.what());
        }
    }

    template <typename Context>
    static std::string signAccessToken(Context& c, const JwtPayload& payload) {
        return sign(c, payload, "JWT_SECRET", "access", "JWT_EXPIRES_IN", std::chrono::hours(1));
    }

    template <typename Context>
    static std::string signRefreshToken(Context& c, const JwtPayload& payload) {
        return sign(c, payload, "JWT_REFRESH_SECRET", "refresh", "JWT_REFRESH_EXPIRES_IN", std::chrono::hours(24 * 30));
    }

    template <typename Context>
    static JwtPayload verifyAccessToken(Context& c, std::string_view token) {
        return verify(c, token, "JWT_SECRET", "access");
    }

    template <typename Context>
    static JwtPayload verifyRefreshToken(Context& c, std::string_view token) {
        return verify(c, token, "JWT_REFRESH_SECRET", "refresh");
    }
};

class LoginRateLimiter {
  public:
    static constexpr int limit = 5;
    static constexpr std::string_view windowMilliseconds = "900000";

    template <typename Context>
    ruvia::task<bool> locked(Context& context, std::string_view username) {
        const std::vector<std::string> replyArguments{ "GET", entities::LoginFailureCounter::key(username) };
        const auto reply =
            co_await context.redis().command(std::vector<std::string_view>(replyArguments.begin(), replyArguments.end()));
        if (reply.kind() == ruvia::redis_value::kind_type::null) {
            co_return false;
        }
        if (reply.kind() != ruvia::redis_value::kind_type::string) {
            throw std::runtime_error("invalid login rate limit state");
        }
        co_return entities::LoginFailureCounter::decode(reply.string()).failures >= limit;
    }

    template <typename Context>
    ruvia::task<int> failure(Context& context, std::string_view username) {
        static constexpr std::string_view script = R"lua(
local failures = redis.call('INCR', KEYS[1])
if failures == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
return failures
)lua";
        const std::vector<std::string> replyArguments{ "EVAL", std::string(script), "1", entities::LoginFailureCounter::key(username), std::string(windowMilliseconds) };
        const auto reply = co_await context.redis().command(std::vector<std::string_view>(replyArguments.begin(), replyArguments.end()));
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            throw std::runtime_error("invalid login rate limit increment");
        }
        co_return static_cast<int>(reply.integer());
    }

    template <typename Context>
    ruvia::task<void> clear(Context& context, std::string_view username) {
        const std::vector<std::string> delArguments{ "DEL", entities::LoginFailureCounter::key(username) };
        (void)co_await context.redis().command(std::vector<std::string_view>(delArguments.begin(), delArguments.end()));
    }
};

class AuthService {
  public:
    explicit AuthService(LoginRateLimiter& limiter) : limiter_(limiter) {}

    static AuthService& instance() {
        thread_local LoginRateLimiter limiter;
        thread_local AuthService service(limiter);
        return service;
    }

    template <typename Context>
    static ruvia::task<void> requirePermission(Context& c, std::string_view userId, std::string_view permission) {
        auto granted = [&c, userId, permission]() -> ruvia::task<bool> {
            ruvia::db_query expressions;
            auto query = enabledRoles(c, userId);
            query.template join<service::user::entities::UserEntity>(ruvia::db_join_type::inner, "u", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(service::user::entities::UserEntity::column<"id">().with_alias("u").to_expr(), ruvia::db_binary_operator::equal, service::user::entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr()).expression(expressions)).owned()))
                .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::binary(service::user::entities::UserEntity::column<"status">().with_alias("u").to_expr(), ruvia::db_binary_operator::equal, ruvia::db_expr::value("enabled").expression(expressions)).expression(expressions), ruvia::db_binary_operator::and_, ruvia::db_expr::unary(ruvia::db_unary_operator::is_null, service::user::entities::UserEntity::column<"deleted_at">().with_alias("u").to_expr()).expression(expressions)).expression(expressions)).owned()))
                .and_where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(ruvia::db_expr::binary(service::role::entities::RoleEntity::column<"code">().with_alias("r").to_expr(), ruvia::db_binary_operator::equal, ruvia::db_expr::value("superadmin").expression(expressions)).expression(expressions), ruvia::db_binary_operator::or_, ruvia::db_expr::binary(ruvia::db_expr::binary(service::role::entities::RoleEntity::column<"permissions">().with_alias("r").to_expr(), ruvia::db_binary_operator::json_has_key, ruvia::db_expr::value("*").expression(expressions)).expression(expressions), ruvia::db_binary_operator::or_, ruvia::db_expr::binary(service::role::entities::RoleEntity::column<"permissions">().with_alias("r").to_expr(), ruvia::db_binary_operator::json_has_key, ruvia::db_expr::value(permission).expression(expressions)).expression(expressions)).expression(expressions)).expression(expressions)).owned()));
            co_return co_await query.get_exists();
        };
        bool allowed = false;
        // Live connections share the answer until the next authorization change.
        if constexpr (requires { c.template authorization<bool>(std::string{}, granted); }) {
            allowed = co_await c.template authorization<bool>("permission:" + std::string(userId) + ':' + std::string(permission), granted);
        } else {
            allowed = co_await granted();
        }
        if (!allowed) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
        }
    }

    template <typename Context>
    ruvia::task<LoginResultDto> login(Context& c, const LoginBody& body) {
        const std::string username(body.get<"username">().view());
        const std::string password(body.get<"password">().view());
        if (co_await limiter_.locked(c, username)) {
            service::common::fail(11003, "登录失败次数过多，请 15 分钟后再试", 429);
        }

        ruvia::db_find_options options;
        options.where_ = service::user::entities::UserEntity::column<"username">() == username &&
            service::user::entities::UserEntity::column<"deleted_at">().is_null();
        const auto user = co_await c.db().template repository<service::user::entities::UserEntity>().find_one(options);

        if (!user || !service::utils::comparePassword(password, user->template get<"password_hash">())) {
            const int remaining = LoginRateLimiter::limit - co_await limiter_.failure(c, username);
            const auto message = remaining > 0 ? "用户名或密码错误，还剩 " +
                    std::to_string(remaining) + " 次尝试机会"
                                               : "登录失败次数过多，请 15 分钟后再试";
            service::common::fail(11001, message, remaining > 0 ? 401 : 429);
        }

        if (user->template get<"status">() != "enabled") {
            service::common::fail(11002, "用户已被禁用", 403);
        }
        co_await limiter_.clear(c, username);

        const std::string userId(user->template get<"id">());
        const std::string nickname(user->template is_null<"nickname">() ? std::string_view{} : user->template get<"nickname">());
        const std::string status(user->template get<"status">());
        JwtPayload payload{ userId, username };
        LoginResultDto result;
        result.set<"token">(AuthTokenService::signAccessToken(c, payload))
            .template set<"refreshToken">(AuthTokenService::signRefreshToken(c, payload))
            .template set<"user">(co_await buildUser(c, userId, username, nickname, status));
        co_return result;
    }

    template <typename Context>
    ruvia::task<LoginResultDto> refresh(Context& c, const RefreshBody& body) {
        JwtPayload payload;
        try {
            payload = AuthTokenService::verifyRefreshToken(c, body.get<"refreshToken">().view());
        } catch (...) {
            service::common::fail(service::common::kTokenInvalidErrorCode, "刷新令牌无效", 401);
        }
        ruvia::db_find_options options;
        options.where_ = service::common::database::activeId<service::user::entities::UserEntity>(payload.userId);
        const auto user = co_await c.db().template repository<service::user::entities::UserEntity>().find_one(options);
        if (!user) {
            service::common::fail(11008, "用户不存在", 404);
        }
        if (user->template get<"status">() != "enabled") {
            service::common::fail(11002, "用户已被禁用", 403);
        }

        const std::string userId(user->template get<"id">());
        const std::string username(user->template get<"username">());
        const std::string nickname(user->template is_null<"nickname">() ? std::string_view{} : user->template get<"nickname">());
        const std::string status(user->template get<"status">());
        JwtPayload next{ userId, username };
        LoginResultDto result;
        result.set<"token">(AuthTokenService::signAccessToken(c, next))
            .template set<"refreshToken">(AuthTokenService::signRefreshToken(c, next))
            .template set<"user">(co_await buildUser(c, userId, username, nickname, status));
        co_return result;
    }

    template <typename Context>
    ruvia::task<AuthUserInfoDto> current(Context& c, std::string_view userId) {
        ruvia::db_find_options options;
        options.where_ = service::common::database::activeId<service::user::entities::UserEntity>(userId);
        const auto user = co_await c.db().template repository<service::user::entities::UserEntity>().find_one(options);
        if (!user) {
            service::common::fail(11008, "用户不存在", 404);
        }
        if (user->template get<"status">() != "enabled") {
            service::common::fail(11002, "用户已被禁用", 403);
        }
        co_return co_await buildUser(c, userId, std::string(user->template get<"username">()), std::string(user->template is_null<"nickname">() ? std::string_view{} : user->template get<"nickname">()), std::string(user->template get<"status">()));
    }

  private:
    template <typename Context>
    static ruvia::db_query_builder<service::role::entities::RoleEntity, ruvia::db_executor>
    enabledRoles(Context& c, std::string_view userId) {
        ruvia::db_query expressions;
        auto query = c.db().template repository<service::role::entities::RoleEntity>().query_builder("r");
        query.template join<service::user::entities::UserRoleEntity>(ruvia::db_join_type::inner, "ur", ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(service::user::entities::UserRoleEntity::column<"role_id">().with_alias("ur").to_expr(), ruvia::db_binary_operator::equal, service::role::entities::RoleEntity::column<"id">().with_alias("r").to_expr()).expression(expressions)).owned()))
            .where(ruvia::db_predicate(ruvia::db_expr(ruvia::db_expr::binary(service::user::entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr(), ruvia::db_binary_operator::equal, ruvia::db_expr::value(userId).expression(expressions)).expression(expressions)).owned()))
            .and_where(ruvia::db_predicate(ruvia::db_expr(service::role::entities::RoleEntity::column<"status">() == "enabled" && service::role::entities::RoleEntity::column<"deleted_at">().is_null()).owned()));
        return query;
    }

    template <typename Context>
    ruvia::task<AuthUserInfoDto> buildUser(Context& c, std::string_view userId, const std::string& username, const std::string& nickname, const std::string& status) {
        AuthUserInfoDto user;
        user.set<"id">(userId).set<"username">(username).set<"nickname">(nickname).set<"status">(
            status
        );

        auto roleQuery = enabledRoles(c, userId);
        roleQuery.select({ { "id" }, { "name" }, { "code" } }).order_by(ruvia::db_expr::column(service::role::entities::RoleEntity::column_name<"id">()));
        const auto roles = co_await roleQuery.get_many();
        auto& roleItems = user.ensure<"roles">();
        for (const auto& row : roles) {
            auto& role = roleItems.emplace_back();
            role.set<"id">(row.template get<"id">())
                .template set<"name">(row.template get<"name">())
                .template set<"code">(row.template get<"code">());
        }

        ruvia::db_query expressions;
        constexpr char kPermissionColumn[] = "permission";
        auto permissionQuery = enabledRoles(c, userId);
        const std::array<ruvia::db_source_column, 1> sourceColumns1{ { { .name_ = kPermissionColumn } } };
        permissionQuery.select({ { kPermissionColumn, ruvia::db_expr::column(kPermissionColumn, "p").expression(expressions) } })
            .distinct()

            .join_function(ruvia::db_join_type::cross, ruvia::db_expr::call("jsonb_array_elements_text", { service::role::entities::RoleEntity::column<"permissions">().with_alias("r").to_expr() }).expression(expressions), "p", {}, { .lateral_ = true, .columns_ = sourceColumns1 })
            .order_by(ruvia::db_expr::column(kPermissionColumn, "p").expression(expressions));
        const auto permissions = co_await permissionQuery.template get_many<service::role::entities::RolePermission>();
        auto& permissionItems = user.ensure<"permissions">();
        for (const auto& row : permissions) {
            permissionItems.emplace_back(row.template get<"permission">());
        }
        co_return user;
    }

  private:
    LoginRateLimiter& limiter_;
};

} // namespace service::auth
