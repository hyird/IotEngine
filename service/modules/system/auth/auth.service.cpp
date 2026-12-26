#include "service/modules/system/auth/auth.service.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include <ruvia/db_installer.h>
#include <ruvia/db_pg_repository.h>
#include <ruvia/db_repository.h>
#include <ruvia/entity_interop.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/database/expression.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/live/live.message.h"
#include "service/common/types/uuid.h"
#include "service/entities/auth.entity.h"
#include "service/entities/outbox.entity.h"
#include "service/infra/database/commit.h"
#include "service/infra/security/password.h"
#include "service/infra/worker/uuid_v7.h"
#include "service/modules/system/auth/auth.entity.h"
#include "service/modules/system/dept/dept.service.h"
#include "service/modules/system/identity/identity.service.h"
#include "service/modules/system/role/role.service.h"
#include "service/utils/crypto.h"

namespace service::auth {

namespace {

namespace sql = service::common::database;

class LoginRateLimiter final {
  public:
    static constexpr int limit = 5;
    static constexpr int ipLimit = 25;
    static constexpr int refreshLimit = 30;
    static constexpr std::string_view windowMilliseconds = "900000";
    static constexpr std::string_view refreshWindowMilliseconds = "60000";

    static ruvia::task<bool> lockedKey(ruvia::redis_executor redisExecutor, std::string_view redisKey, int threshold) {
        const auto reply = co_await redisExecutor.get(redisKey);
        if (!reply) {
            co_return false;
        }
        co_return entities::LoginFailureCounter::decode(*reply).failures >= threshold;
    }

    static ruvia::task<bool> lockedAny(ruvia::redis_executor redisExecutor, std::string_view ipScope, std::string_view pairScope) {
        const auto values = co_await redisExecutor.mget(
            entities::LoginFailureCounter::key(ipScope),
            entities::LoginFailureCounter::key(pairScope)
        );
        const bool ipLocked = values[0] && entities::LoginFailureCounter::decode(*values[0]).failures >= ipLimit;
        const bool pairLocked = values[1] && entities::LoginFailureCounter::decode(*values[1]).failures >= limit;
        co_return ipLocked || pairLocked;
    }

    static ruvia::task<std::int64_t> incrementKey(ruvia::redis_executor redisExecutor, std::string_view redisKey, std::string_view windowMs) {
        const std::array<std::string_view, 1> keys{ redisKey };
        const std::array<std::string_view, 1> args{ windowMs };
        static const ruvia::redis_script increment{ entities::kIncrementRateLimitScript };
        const auto reply = co_await redisExecutor.eval_script(increment, keys, args);
        if (reply.kind() != ruvia::redis_value::kind_type::integer || reply.integer() < 1) {
            throw std::runtime_error("invalid rate limit increment");
        }
        co_return reply.integer();
    }

    static ruvia::task<std::int64_t> failure(ruvia::redis_executor redisExecutor, std::string_view scope) {
        const auto key = entities::LoginFailureCounter::key(scope);
        co_return co_await incrementKey(std::move(redisExecutor), key, windowMilliseconds);
    }

    static ruvia::task<void> clear(ruvia::redis_executor redisExecutor, std::string_view scope) {
        (void)co_await redisExecutor.del(entities::LoginFailureCounter::key(scope));
    }
};

using Revocation = service::entities::OutboxEventEntity;

Revocation sessionRevocation(service::common::UuidV7State& state, std::string_view id) {
    Revocation event;
    event.set<"id">(service::infra::nextUuidV7(state));
    event.set<"event_type">(service::message::live::kAuthRevoked);
    event.set<"aggregate_type">("session");
    event.set<"aggregate_id">(id);
    event.set<"action">("revoke");
    event.set<"schema_version">(1);
    return event;
}

ruvia::task<bool> revokeSession(ruvia::db_transaction& tx, service::common::UuidV7State& state, const JwtPayload& payload) {
    using Session = service::entities::AuthSessionEntity;
    auto revoke = tx.repository<Session>().update_builder();
    revoke.set(Session::column<"revoked_at">().set_now())
        .set(Session::column<"updated_at">().set_now())
        .where(Session::column<"id">() == payload.sessionId && Session::column<"user_id">() == payload.userId && Session::column<"revoked_at">().is_null());
    if ((co_await revoke.execute()).affected_rows() == 0) {
        co_return false;
    }
    const auto event = sessionRevocation(state, payload.sessionId);
    (void)co_await tx.repository<Revocation>().insert(event);
    co_return true;
}

template <typename Database>
ruvia::task<service::common::Result<AuthUserInfoDto>> buildUser(
    Database& database,
    std::string_view userId,
    std::string_view username,
    std::string_view nickname,
    std::string_view status
) {
    AuthUserInfoDto user;
    user.set<"id">(userId).set<"username">(username).set<"nickname">(nickname).set<"status">(status);

    const auto authority = co_await role::RoleService::authority(database, userId, role::RoleService::Scope::Active, &user.ensure<"roles">());
    if (!authority) {
        co_return service::common::err(authority.error());
    }
    auto& permissionItems = user.ensure<"permissions">();
    for (const auto& permission : authority->permissions) {
        permissionItems.emplace_back(permission);
    }
    co_return user;
}

} // namespace

ruvia::task<std::vector<std::string>> AuthService::revokeUserSessions(ruvia::db_transaction& tx, service::common::UuidV7State& state, std::string_view userId) {
    // The caller holds the account lock shared by login/refresh. RETURNING
    // identifies exactly the sessions this transaction revoked, even if a
    // logout raced it. A later login can never be a target of an outbox retry.
    using Session = service::entities::AuthSessionEntity;
    auto revoke = tx.repository<Session>().update_builder();
    revoke.set(Session::column<"revoked_at">().set_now())
        .set(Session::column<"updated_at">().set_now())
        .where(Session::column<"user_id">() == userId && Session::column<"revoked_at">().is_null())
        .returning({ { "id", sql::text(Session::column<"id">().to_expr()) } });
    auto ids = co_await revoke.get_scalars<std::string>();
    constexpr std::size_t batchSize = 512;
    std::vector<Revocation> events;
    events.reserve((std::min)(ids.size(), batchSize));
    for (const auto& id : ids) {
        events.push_back(sessionRevocation(state, id));
        if (events.size() == batchSize) {
            (void)co_await tx.repository<Revocation>().insert(events);
            events.clear();
        }
    }
    if (!events.empty()) {
        (void)co_await tx.repository<Revocation>().insert(events);
    }
    co_return ids;
}

void AuthService::invalidateLocal(AuthSessionCache& cache, std::span<const std::string> sessionIds) {
    for (const auto& id : sessionIds) {
        cache.applyRevocation("session", id);
    }
}

void AuthService::invalidateLocal(const service::middleware::RequestContext& c, std::span<const std::string> sessionIds) {
    if (const auto cache = sessionCache(c)) {
        invalidateLocal(*cache, sessionIds);
    }
}

bool AuthService::isCachedSessionRevoked(const AuthSessionCache& cache, const service::middleware::AuthenticatedUser& user) {
    return cache.isKnownRevoked(user.sessionId, user.authEpoch);
}

ruvia::task<service::common::Result<void>> AuthService::verifyActiveSession(
    ruvia::db_executor database,
    std::shared_ptr<AuthSessionCache> cache,
    service::middleware::AccessTokenCheck& check
) {
    if (!ruvia::uuid::try_parse(check.sessionId) || !ruvia::uuid::try_parse(check.userId)) {
        co_return service::common::err(service::common::kTokenInvalidErrorCode, "Token 无效", 401);
    }
    if (cache && cache->isKnownRevoked(check.sessionId, check.authEpoch)) {
        co_return service::common::err(service::common::kTokenInvalidErrorCode, "Token 已失效", 401);
    }
    using Session = service::entities::AuthSessionEntity;
    auto query = database.repository<Session>().query_builder("s");
    const auto expires = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, Session::column<"expires_at">("s").to_expr());
    const auto now = ruvia::pg_expr::extract(ruvia::pg_date_part::epoch, ruvia::pg_expr::clock_timestamp());
    const auto remaining = ruvia::db_expr::call("floor", { (expires - now) * sql::integer(1000) }).cast(ruvia::db_data_type::big_int);
    query.select({ { "remaining_ms", remaining } })
        .inner_join(identity::sessionOwnerQuery(check.userId, check.tokenVersion), "u", ruvia::db_expr::table_column("u", "id") == Session::column<"user_id">("s").to_expr())
        .where(Session::column<"id">("s").to_expr() == sql::uuid(check.sessionId))
        .and_where(Session::column<"revoked_at">("s").is_null())
        .and_where(Session::column<"token_version">("s") == check.tokenVersion);
    for (;;) {
        const auto verification = cache ? cache->beginVerification() : AuthSessionCache::Verification{};
        const auto started = std::chrono::steady_clock::now();
        const auto ttl = co_await query.get_scalar<std::int64_t>();
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started);
        if (!ttl || *ttl <= elapsed.count() || (check.expiresAt && std::chrono::system_clock::now() >= *check.expiresAt) ||
            (cache && cache->isKnownRevoked(check.sessionId, verification.authEpoch))) {
            co_return service::common::err(service::common::kTokenInvalidErrorCode, "Token 已失效", 401);
        }
        if (!cache || !cache->needsRecheck(verification)) {
            check.authEpoch = verification.authEpoch;
            co_return service::common::Result<void>{};
        }
        // A gap, legacy event or tombstone reclamation crossed this read.
        // Do not accept its pre-invalidation snapshot.
    }
}

ruvia::task<service::common::Result<void>> AuthService::requirePermission(
    service::middleware::RequestContext& c,
    std::string_view userId,
    std::string_view permission
) {
    auto granted = [&c, userId, permission]() -> ruvia::task<service::common::Result<bool>> {
        const auto authority = co_await role::RoleService::authority(db(c), userId, role::RoleService::Scope::Resource);
        if (!authority) {
            co_return service::common::err(authority.error());
        }
        c.bindRequestAcl(service::middleware::RequestAclSnapshot{
            .userId = std::string(userId),
            .departmentId = authority->departmentId,
            .departmentPath = authority->departmentPath,
            .superadmin = authority->allows("*"),
        });
        c.bindRequestDeviceActor(service::middleware::RequestDeviceActorSnapshot{
            .userId = std::string(userId),
            .departmentPath = authority->enabledDepartmentPath,
            .superadmin = authority->superadmin,
            .canEdit = authority->allows("iot:device:edit"),
            .canDelete = authority->allows("iot:device:delete"),
            .canShare = authority->allows("iot:device:share"),
            .canCommand = authority->allows("iot:device:command"),
            .canGroupShare = authority->allows("iot:device-group:share"),
        });
        co_return authority->allows(permission);
    };
    const auto allowed = co_await c.authorization<service::common::Result<bool>>(
        "permission:" + std::string(userId) + ':' + std::string(permission),
        granted
    );
    if (!allowed) {
        co_return service::common::err(allowed.error());
    }
    if (!*allowed) {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<LoginResultDto>> AuthService::login(
    service::middleware::RequestContext& c,
    const LoginBody& body,
    std::string_view clientIp,
    std::string_view userAgent
) {
    const std::string username(body.get<"username">().view());
    const std::string password(body.get<"password">().view());
    const std::string ipScope = "ip:" + std::string(clientIp);
    const std::string pairScope = "ip-user:" + std::string(clientIp) + ":" + username;
    if (co_await LoginRateLimiter::lockedAny(redis(c), ipScope, pairScope)) {
        co_return service::common::err(kLoginRateLimitedErrorCode, "登录失败次数过多，请 15 分钟后再试", 429);
    }

    auto user = co_await identity::loginCredentials(db(c), username);
    if (!user || !(co_await service::infra::comparePasswordAsync(c.worker(), password, std::move(user->passwordHash), c.stop_token()))) {
        const auto ipFailures = co_await LoginRateLimiter::failure(redis(c), ipScope);
        const auto pairFailures = co_await LoginRateLimiter::failure(redis(c), pairScope);
        const auto remaining = (std::min)(LoginRateLimiter::ipLimit - ipFailures, LoginRateLimiter::limit - pairFailures);
        const auto message = remaining > 0 ? "用户名或密码错误，还剩 " +
                std::to_string(remaining) + " 次尝试机会"
                                           : "登录失败次数过多，请 15 分钟后再试";
        if (remaining > 0) {
            co_return service::common::err(kInvalidCredentialsErrorCode, message, 401);
        }
        co_return service::common::err(kLoginRateLimitedErrorCode, message, 429);
    }

    if (!user->enabled) {
        co_return service::common::err(kAccountDisabledErrorCode, "用户已被禁用", 403);
    }
    co_await LoginRateLimiter::clear(redis(c), pairScope);

    const auto& userId = user->id;
    const auto tokenVersion = user->tokenVersion;
    const auto sessionId = service::infra::nextUuidV7(c.worker_state<service::common::UuidV7State>());
    const JwtPayload payload{ userId, username, {}, sessionId, tokenVersion };
    const auto& tokenConfig = c.worker_state<service::common::AuthTokenConfig>();
    const auto accessToken = AuthTokenService::signAccessToken(tokenConfig, payload);
    const auto refreshToken = AuthTokenService::signRefreshToken(tokenConfig, payload);
    const auto refreshHash = service::utils::sha256Hex(refreshToken);
    const auto refreshDuration = tokenConfig.refreshExpiresIn;

    using Session = service::entities::AuthSessionEntity;
    using Type = ruvia::db_data_type;
    const std::vector<ruvia::pg_named_argument> secsArg{
        { "secs", (ruvia::db_expr::value(static_cast<double>(refreshDuration.count()))).cast(Type::double_) }
    };
    const auto expiresExpr = ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, secsArg);
    const std::array<std::string_view, 7> cols{
        Session::column_name<"id">(),
        Session::column_name<"user_id">(),
        Session::column_name<"refresh_token_hash">(),
        Session::column_name<"token_version">(),
        Session::column_name<"expires_at">(),
        Session::column_name<"client_ip">(),
        Session::column_name<"user_agent">(),
    };
    ruvia::db_values_builder values(cols);
    values.row({
        sql::uuid(sessionId),
        sql::uuid(userId),
        ruvia::db_expr::value(refreshHash),
        ruvia::db_expr::value(tokenVersion),
        expiresExpr,
        ruvia::db_expr::value(clientIp),
        ruvia::db_expr::value(userAgent),
    });
    auto database = db(c);
    co_return co_await infra::database::inTransaction(database, [&userId, tokenVersion, &cols, &values, &accessToken, &refreshToken](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<LoginResultDto>> {
        const auto owner = co_await identity::lockSessionOwner(tx, userId, tokenVersion);
        if (!owner) {
            co_return service::common::err(kInvalidCredentialsErrorCode, "用户名或密码错误", 401);
        }
        auto insertSession = tx.repository<Session>().insert_builder();
        insertSession.insert_from(cols, values.query());
        (void)co_await insertSession.execute();
        auto builtUser = co_await buildUser(tx, owner->id, owner->username, owner->nickname, owner->status);
        if (!builtUser) {
            co_return service::common::err(std::move(builtUser.error()));
        }
        LoginResultDto result;
        result.set<"token">(accessToken).set<"refreshToken">(refreshToken).set<"user">(std::move(*builtUser));
        co_return result;
    });
}

ruvia::task<service::common::Result<LoginResultDto>> AuthService::refresh(
    service::middleware::RequestContext& c,
    const RefreshBody& body,
    std::string_view clientIp
) {
    const auto rateKey = entities::LoginFailureCounter::refreshKey(clientIp);
    if (co_await LoginRateLimiter::lockedKey(redis(c), rateKey, LoginRateLimiter::refreshLimit)) {
        co_return service::common::err(kLoginRateLimitedErrorCode, "刷新请求过于频繁，请稍后再试", 429);
    }

    const std::string rawToken(body.get<"refreshToken">().view());
    JwtPayload payload;
    bool verifiedToken = false;
    try {
        payload = AuthTokenService::verifyRefreshToken(c, rawToken);
        verifiedToken = true;
    } catch (const JwtInvalidError&) {
        verifiedToken = false;
    } catch (const JwtExpiredError&) {
        verifiedToken = false;
    }
    if (!verifiedToken) {
        (void)co_await LoginRateLimiter::incrementKey(redis(c), rateKey, LoginRateLimiter::refreshWindowMilliseconds);
        co_return service::common::err(service::common::kTokenInvalidErrorCode, "刷新令牌无效", 401);
    }

    const auto presentedHash = service::utils::sha256Hex(rawToken);
    using Session = service::entities::AuthSessionEntity;
    using Type = ruvia::db_data_type;

    enum class RefreshFailure { Missing,
                                Invalid,
                                Conflict };
    using RefreshResult = std::variant<LoginResultDto, RefreshFailure>;

    // Return rejections as ok-Result rather than err so any revocation commits before the 401.
    bool revoked = false;
    auto rotation = co_await infra::database::commitAndNotify(
        infra::database::onRow<Session>(c, payload.sessionId),
        [&c, &payload, &presentedHash, &revoked](ruvia::db_transaction& tx) -> ruvia::task<service::common::Result<RefreshResult>> {
            const auto user = co_await identity::lockSessionOwner(tx, payload.userId, payload.tokenVersion);
            auto sessionBuilder = tx.repository<Session>().query_builder("s");
            sessionBuilder.select({
                                      { "user_id", Session::column<"user_id">("s").to_expr().cast(Type::text) },
                                      Session::column<"refresh_token_hash">("s").select(),
                                      Session::column<"token_version">("s").select(),
                                      { "revoked", Session::column<"revoked_at">("s").is_not_null() },
                                      { "expired", Session::column<"expires_at">("s").to_expr() <= ruvia::pg_expr::clock_timestamp() },
                                  })
                .where(Session::column<"id">("s").to_expr() == sql::uuid(payload.sessionId))
                .lock({ .mode_ = ruvia::db_row_lock::update });
            const auto session = co_await sessionBuilder.get_first<entities::RefreshSession>();
            if (!session) {
                co_return RefreshResult{ RefreshFailure::Missing };
            }
            const auto& sessionUserId = session->get<"user_id">();
            const auto& storedHash = session->get<"refresh_token_hash">();
            const bool isRevoked = session->get<"revoked">();
            const bool isExpired = session->get<"expired">();

            const bool hashMatches = ruvia::constant_time_bytes_equal(std::as_bytes(std::span(storedHash)), std::as_bytes(std::span(presentedHash)));
            if (isRevoked || isExpired || !user || sessionUserId != payload.userId || session->get<"token_version">() != payload.tokenVersion || !hashMatches) {
                revoked = co_await revokeSession(tx, c.worker_state<service::common::UuidV7State>(), payload);
                co_return RefreshResult{ RefreshFailure::Invalid };
            }

            JwtPayload next{ user->id, user->username, {}, payload.sessionId, user->tokenVersion };
            const auto& tokenConfig = c.worker_state<service::common::AuthTokenConfig>();
            auto nextAccess = AuthTokenService::signAccessToken(tokenConfig, next);
            auto nextRefresh = AuthTokenService::signRefreshToken(tokenConfig, next);
            const auto nextHash = service::utils::sha256Hex(nextRefresh);
            const auto refreshDuration = tokenConfig.refreshExpiresIn;
            const std::vector<ruvia::pg_named_argument> secsArg{
                { "secs", (ruvia::db_expr::value(static_cast<double>(refreshDuration.count()))).cast(Type::double_) }
            };
            const auto expiresExpr = ruvia::pg_expr::clock_timestamp() + ruvia::pg_expr::call("make_interval", {}, secsArg);

            auto casUpdate = tx.repository<Session>().update_builder();
            casUpdate
                .set(Session::column<"refresh_token_hash">().set(nextHash))
                .set(Session::column<"expires_at">().set(expiresExpr))
                .set(Session::column<"updated_at">().set_now())
                .where(Session::column<"id">().to_expr() == sql::uuid(payload.sessionId))
                .and_where(Session::column<"refresh_token_hash">() == presentedHash)
                .and_where(Session::column<"revoked_at">().is_null());
            if ((co_await casUpdate.execute()).affected_rows() != 1) {
                revoked = co_await revokeSession(tx, c.worker_state<service::common::UuidV7State>(), payload);
                co_return RefreshResult{ RefreshFailure::Conflict };
            }
            auto builtUser = co_await buildUser(tx, user->id, user->username, user->nickname, user->status);
            if (!builtUser) {
                co_return service::common::err(std::move(builtUser.error()));
            }
            LoginResultDto result;
            result.set<"token">(std::move(nextAccess)).set<"refreshToken">(std::move(nextRefresh)).set<"user">(std::move(*builtUser));
            co_return RefreshResult{ std::move(result) };
        },
        [&](const RefreshResult&) {
            if (revoked) {
                common::outboxReady(c);
            }
        }
    );

    if (!rotation) {
        co_return service::common::err(std::move(rotation.error()));
    }
    if (const auto* failure = std::get_if<RefreshFailure>(&*rotation)) {
        std::string_view message = "刷新令牌无效";
        if (*failure != RefreshFailure::Missing) {
            invalidateLocal(c, { &payload.sessionId, 1 });
            message = *failure == RefreshFailure::Conflict ? "刷新令牌并发冲突，会话已注销" : "刷新令牌无效或已失效";
        }
        (void)co_await LoginRateLimiter::incrementKey(redis(c), rateKey, LoginRateLimiter::refreshWindowMilliseconds);
        co_return service::common::err(service::common::kTokenInvalidErrorCode, message, 401);
    }

    co_return std::get<LoginResultDto>(std::move(*rotation));
}

ruvia::task<service::common::Result<void>> AuthService::logout(
    service::middleware::RequestContext& c,
    std::string_view authorization
) {
    const auto token = ruvia::extract_bearer_token(authorization);
    if (!token) {
        co_return service::common::Result<void>{};
    }
    JwtPayload payload;
    try {
        payload = AuthTokenService::verifyAccessToken(c, *token);
    } catch (const JwtExpiredError&) {
        co_return service::common::Result<void>{};
    } catch (const JwtInvalidError&) {
        co_return service::common::Result<void>{};
    }
    (void)co_await infra::database::commitAndNotify(
        infra::database::onRow<service::entities::AuthSessionEntity>(c, payload.sessionId),
        [&c, &payload](ruvia::db_transaction& tx) {
            return revokeSession(tx, c.worker_state<service::common::UuidV7State>(), payload);
        },
        [&](bool revoked) {
            if (revoked) {
                common::outboxReady(c);
            }
        }
    );
    invalidateLocal(c, { &payload.sessionId, 1 });
    co_return service::common::Result<void>{};
}

ruvia::task<service::common::Result<AuthUserInfoDto>> AuthService::current(ruvia::db_executor database, std::string_view userId) {
    const auto user = co_await identity::account(database, userId);
    if (!user) {
        co_return service::common::err(kRefreshTokenNotFoundErrorCode, "用户不存在", 404);
    }
    if (user->status != "enabled") {
        co_return service::common::err(kAccountDisabledErrorCode, "用户已被禁用", 403);
    }
    co_return co_await buildUser(database, user->id, user->username, user->nickname, user->status);
}
} // namespace service::auth
