#pragma once
#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include <ruvia/app.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/jwt.h>
#include <ruvia/model_json.h>
#include <ruvia/redis_executor.h>

#include "service/common/database.h"
#include "service/common/http.h"
#include "service/common/message_live.h"
#include "service/common/uuid.h"
#include "service/common/worker.h"
#include "service/middleware/auth.h"
#include "service/modules/system/auth/auth.entity.h"
#include "service/modules/system/auth/auth.error.h"
#include "service/modules/system/auth/auth.types.h"
#include "service/modules/system/dept/dept.entity.h"
#include "service/modules/system/outbox/outbox.service.h"
#include "service/modules/system/role/role.entity.h"
#include "service/modules/system/role/role.types.h"
#include "service/modules/system/user/user.entity.h"
#include "service/utils/crypto.h"
#include "service/utils/log.h"
#include "service/utils/password.h"
#include "service/utils/redis.h"
#include "service/utils/text.h"
#include "service/utils/uuid.h"

namespace service::auth {

namespace sql = service::common::database;

class AuthSessionCache final {
  public:
    using Clock = std::chrono::steady_clock;

    static constexpr std::size_t kMaxEntries = 8192;
    static constexpr auto kCacheTtl = std::chrono::seconds(15);
    static constexpr auto kTombstoneTtl = std::chrono::seconds(120);

    void applyRevocation(std::string_view kind, std::string_view targetId) {
        if (kind == "invalidate") {
            sessions_.clear();
            return;
        }
        if (kind == "all") {
            ++globalEpoch_;
            sessions_.clear();
            return;
        }
        if (kind == "user") {
            const auto nextEpoch = ++globalEpoch_;
            userEpochs_[std::string(targetId)] = nextEpoch;
            for (auto it = sessions_.begin(); it != sessions_.end();) {
                if (it->second.userId == targetId) {
                    recordRevokedSession(it->first);
                    it = sessions_.erase(it);
                } else {
                    ++it;
                }
            }
            if (userEpochs_.size() > kMaxEntries) {
                userEpochs_.clear();
            }
            return;
        }
        if (kind == "session" && !targetId.empty()) {
            sessions_.erase(std::string(targetId));
            recordRevokedSession(targetId);
        }
    }

    [[nodiscard]] std::uint64_t epochFor(std::string_view userId) const {
        if (const auto found = userEpochs_.find(std::string(userId)); found != userEpochs_.end()) {
            return (std::max)(globalEpoch_, found->second);
        }
        return globalEpoch_;
    }

    [[nodiscard]] bool isKnownRevoked(std::string_view userId, std::string_view sessionId, std::uint64_t authEpoch) const {
        if (!sessionId.empty()) {
            if (const auto found = revokedSessions_.find(std::string(sessionId));
                found != revokedSessions_.end() && Clock::now() < found->second) {
                return true;
            }
        }
        if (authEpoch != 0 && epochFor(userId) != authEpoch) {
            return true;
        }
        return false;
    }

    [[nodiscard]] std::optional<std::uint64_t> lookupVerified(
        std::string_view sessionId,
        std::string_view userId,
        std::int64_t tokenVersion
    ) {
        if (sessionId.empty()) {
            return std::nullopt;
        }
        const auto now = Clock::now();
        if (const auto revoked = revokedSessions_.find(std::string(sessionId)); revoked != revokedSessions_.end()) {
            if (now < revoked->second) {
                return std::nullopt;
            }
            revokedSessions_.erase(revoked);
        }
        const auto found = sessions_.find(std::string(sessionId));
        if (found == sessions_.end()) {
            return std::nullopt;
        }
        if (now >= found->second.expiresAt ||
            found->second.userId != userId ||
            found->second.tokenVersion != tokenVersion) {
            sessions_.erase(found);
            return std::nullopt;
        }
        return epochFor(userId);
    }

    void storeVerified(std::string_view sessionId, std::string_view userId, std::int64_t tokenVersion) {
        if (sessions_.size() >= kMaxEntries) {
            sessions_.clear();
        }
        sessions_.insert_or_assign(
            std::string(sessionId),
            Entry{ std::string(userId), tokenVersion, Clock::now() + kCacheTtl }
        );
    }

    void recordRevokedSession(std::string_view sessionId) {
        if (sessionId.empty()) {
            return;
        }
        if (revokedSessions_.size() >= kMaxEntries) {
            revokedSessions_.clear();
        }
        revokedSessions_.insert_or_assign(std::string(sessionId), Clock::now() + kTombstoneTtl);
    }

  private:
    struct Entry final {
        std::string userId;
        std::int64_t tokenVersion{};
        Clock::time_point expiresAt{};
    };

    std::uint64_t globalEpoch_{ 1 };
    std::unordered_map<std::string, std::uint64_t> userEpochs_;
    std::unordered_map<std::string, Entry> sessions_;
    std::unordered_map<std::string, Clock::time_point> revokedSessions_;
};

class AuthTokenService final {
  public:
    static std::string requiredSecret(const ruvia::env& env, std::string_view name) {
        const auto access = env.get("JWT_SECRET");
        const auto refresh = env.get("JWT_REFRESH_SECRET");
        if (access && refresh && *access == *refresh) {
            throw std::runtime_error("JWT_REFRESH_SECRET must differ from JWT_SECRET");
        }
        const auto value = env.get(name);
        if (!value || value->size() < 32) {
            throw std::runtime_error(std::string(name) + " must contain at least 32 characters");
        }
        return std::string(*value);
    }

    static std::chrono::seconds duration(std::string_view value, std::chrono::seconds fallback, std::string_view name = "JWT_EXPIRES_IN") {
        if (value.empty()) {
            return fallback;
        }
        return service::utils::parsePositiveDuration(value, name);
    }

    template <typename Context>
    static std::string sign(Context& c, const JwtPayload& payload, std::string_view secretName, std::string_view type, std::string_view durationName, std::chrono::seconds fallback) {
        const auto secret = requiredSecret(c.env(), secretName);
        ruvia::jwt_sign_options options;
        options.key_ = ruvia::jwt_signing_key::hs256(secret);
        options.issuer_ = "iot-engine";
        options.audience_ = "iot-engine-web";
        options.subject_ = payload.userId;
        options.expires_in_ = duration(c.env().get(durationName).value_or(""), fallback, durationName);
        const auto versionText = std::to_string(payload.tokenVersion);
        const std::array<ruvia::jwt_claim_view, 5> claims{ {
            { .name_ = "user_id", .value_ = payload.userId },
            { .name_ = "username", .value_ = payload.username },
            { .name_ = "token_type", .value_ = type },
            { .name_ = "sid", .value_ = payload.sessionId },
            { .name_ = "ver", .value_ = versionText },
        } };
        options.claims_ = claims;
        return ruvia::sign_jwt(options).value();
    }

    template <typename Context>
    static JwtPayload verify(Context& c, std::string_view token, std::string_view secretName, std::string_view expectedType) {
        try {
            const auto secret = requiredSecret(c.env(), secretName);
            ruvia::jwt_verify_options options;
            options.token_ = token;
            options.key_ = ruvia::jwt_verifier::hs256(secret);
            options.issuer_ = "iot-engine";
            options.audience_ = "iot-engine-web";
            options.leeway_ = std::chrono::seconds(15);

            const auto verified = ruvia::verify_jwt(options);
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
            const auto sid = decoded.claim("sid");
            const auto ver = decoded.claim("ver");
            if (!id || !username || !type || *type != expectedType || !sid || !ver) {
                throw JwtInvalidError("invalid token payload");
            }
            std::int64_t tokenVersion = 0;
            const auto [verEnd, verEc] = std::from_chars(ver->data(), ver->data() + ver->size(), tokenVersion);
            if (ver->empty() || verEc != std::errc{} || verEnd != ver->data() + ver->size() || tokenVersion < 0) {
                throw JwtInvalidError("invalid token version");
            }
            JwtPayload result;
            result.userId = std::string(*id);
            result.username = std::string(*username);
            result.sessionId = std::string(*sid);
            result.tokenVersion = tokenVersion;
            if (const auto* exp = decoded.expires_at()) {
                result.expiresAt = exp->to_time_point();
            }
            if (!ruvia::uuid::try_parse(result.userId) || result.username.empty() || !ruvia::uuid::try_parse(result.sessionId)) {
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
    static constexpr int ipLimit = 25;
    static constexpr int refreshLimit = 30;
    static constexpr std::string_view windowMilliseconds = "900000";
    static constexpr std::string_view refreshWindowMilliseconds = "60000";

    template <typename Context>
    ruvia::task<bool> lockedKey(Context& context, std::string_view redisKey, int threshold) {
        const auto reply = co_await redis(context).get(redisKey);
        if (!reply) {
            co_return false;
        }
        co_return entities::LoginFailureCounter::decode(*reply).failures >= threshold;
    }

    template <typename Context>
    ruvia::task<int> incrementKey(Context& context, std::string_view redisKey, std::string_view windowMs) {
        static constexpr std::string_view script = R"lua(
local failures = redis.call('INCR', KEYS[1])
if failures == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[1]) end
return failures
)lua";
        const std::array<std::string_view, 1> keys{ redisKey };
        const std::array<std::string_view, 1> args{ windowMs };
        const auto reply = co_await redis(context).eval(script, keys, args);
        if (reply.kind() != ruvia::redis_value::kind_type::integer) {
            throw std::runtime_error("invalid rate limit increment");
        }
        co_return static_cast<int>(reply.integer());
    }

    template <typename Context>
    ruvia::task<bool> locked(Context& context, std::string_view scope) {
        co_return co_await lockedKey(context, entities::LoginFailureCounter::key(scope), limit);
    }

    template <typename Context>
    ruvia::task<int> failure(Context& context, std::string_view scope) {
        co_return co_await incrementKey(context, entities::LoginFailureCounter::key(scope), windowMilliseconds);
    }

    template <typename Context>
    ruvia::task<void> clear(Context& context, std::string_view scope) {
        (void)co_await redis(context).del(entities::LoginFailureCounter::key(scope));
    }
};

template <typename Entity, typename Source>
ruvia::db_repository<Entity> authorizationRepository(Source& source) {
    if constexpr (requires { source.template repository<Entity>(); }) {
        return source.template repository<Entity>();
    } else {
        return db(source).template repository<Entity>();
    }
}

struct AclActor final {
    std::string userId;
    std::string departmentId;
    std::string departmentPath;
    bool superadmin{};
};

class ResourceAcl final {
  public:
    static constexpr std::array<std::string_view, 10> kSupportedResourceTypes{
        "device",
        "device_group",
        "link",
        "edge_node",
        "open_access_key",
        "open_webhook",
        "sync_task",
        "alert_rule",
        "gb_device",
        "vpn_network",
    };

    static constexpr std::array<std::string_view, 5> kSupportedActions{
        "read",
        "write",
        "control",
        "share",
        "manage",
    };

    [[nodiscard]] static bool isSupportedResourceType(std::string_view value) noexcept {
        return std::find(kSupportedResourceTypes.begin(), kSupportedResourceTypes.end(), value) != kSupportedResourceTypes.end();
    }

    [[nodiscard]] static bool isSupportedAction(std::string_view value) noexcept {
        return std::find(kSupportedActions.begin(), kSupportedActions.end(), value) != kSupportedActions.end();
    }

    static std::string normalizeActionsJson(const ruvia::array<ruvia::string>& actions) {
        if (actions.empty()) {
            service::common::fail(service::common::kValidationErrorCode, "授权动作不能为空", 400);
        }
        std::vector<std::string> unique;
        for (const auto& entry : actions) {
            const auto view = entry.view();
            if (!isSupportedAction(view)) {
                service::common::fail(service::common::kValidationErrorCode, "不支持的授权动作: " + std::string(view), 400);
            }
            if (std::find(unique.begin(), unique.end(), view) == unique.end()) {
                unique.emplace_back(view);
            }
        }
        std::string json = "[";
        for (std::size_t index = 0; index < unique.size(); ++index) {
            if (index > 0) {
                json.push_back(',');
            }
            json += service::utils::jsonQuoted(unique[index]);
        }
        json.push_back(']');
        return json;
    }

    [[nodiscard]] static ruvia::db_expr actionsMatchExpr(const ruvia::db_expr& actionsCol, std::string_view requiredAction) {
        using Op = ruvia::db_binary_operator;
        const auto has = [&](std::string_view name) {
            return ruvia::pg_expr::json_has_key(actionsCol, name);
        };
        if (requiredAction == "manage") {
            return has("manage");
        }
        if (requiredAction == "write") {
            return ruvia::db_expr::binary(has("write"), Op::or_, has("manage"));
        }
        if (requiredAction == "control") {
            return ruvia::db_expr::binary(has("control"), Op::or_, has("manage"));
        }
        if (requiredAction == "share") {
            return ruvia::db_expr::binary(has("share"), Op::or_, has("manage"));
        }
        // Any valid grant implies "read".
        auto any = ruvia::db_expr::binary(has("read"), Op::or_, has("write"));
        any = ruvia::db_expr::binary(any, Op::or_, has("control"));
        any = ruvia::db_expr::binary(any, Op::or_, has("share"));
        return ruvia::db_expr::binary(any, Op::or_, has("manage"));
    }

    template <typename Source>
    static ruvia::task<AclActor> loadActor(Source& source, std::string_view userId) {
        service::common::requireUuid(service::common::kUnauthorizedErrorCode, userId, "未登录");
        using User = service::user::entities::UserEntity;
        using Dept = service::dept::entities::DeptEntity;
        using UserRole = service::user::entities::UserRoleEntity;
        using Role = service::role::entities::RoleEntity;
        using Op = ruvia::db_binary_operator;
        using Type = ruvia::db_data_type;

        auto query = authorizationRepository<User>(source).query_builder("u");
        const auto isAdminExpr = ruvia::db_expr::coalesce({
            ruvia::pg_expr::bool_or(ruvia::db_expr::binary(ruvia::db_expr::binary(Role::column<"code">("r").to_expr(), Op::equal, ruvia::db_expr::value("superadmin")), Op::or_, ruvia::pg_expr::json_has_key(Role::column<"permissions">("r").to_expr(), "*"))),
            ruvia::db_expr::value(false),
        });
        query.select({
                         { "department_id", ruvia::db_expr::coalesce({ User::column<"department_id">("u").to_expr().cast(Type::text), ruvia::db_expr::value("") }) },
                         { "department_path", ruvia::db_expr::coalesce({ Dept::column<"materialized_path">("d").to_expr(), ruvia::db_expr::value("") }) },
                         { "superadmin", isAdminExpr },
                     })
            .template join<Dept>(ruvia::db_join_type::left, "d", Dept::column<"id">("d").to_expr() == User::column<"department_id">("u").to_expr() && Dept::column<"deleted_at">("d").is_null())
            .template join<UserRole>(ruvia::db_join_type::left, "ur", UserRole::column<"user_id">("ur").to_expr() == User::column<"id">("u").to_expr())
            .template join<Role>(ruvia::db_join_type::left, "r", Role::column<"id">("r").to_expr() == UserRole::column<"role_id">("ur").to_expr() && Role::column<"deleted_at">("r").is_null() && Role::column<"status">("r") == "enabled")
            .where(User::column<"id">("u").to_expr() == sql::uuid(userId))
            .and_where(User::column<"deleted_at">("u").is_null())
            .and_where(User::column<"status">("u") == "enabled")
            .group_by({ User::column<"id">("u").to_expr(), Dept::column<"materialized_path">("d").to_expr() });
        const auto rows = co_await query.get_raw_many();
        if (rows.empty()) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
        }
        AclActor actor;
        actor.userId = std::string(userId);
        actor.departmentId = rows.front()[0].template as<std::string>().value_or(std::string{});
        actor.departmentPath = rows.front()[1].template as<std::string>().value_or(std::string{});
        actor.superadmin = rows.front()[2].template as<bool>().value_or(false);
        co_return actor;
    }

    [[nodiscard]] static ruvia::db_query accessibleIdsQuery(
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view requiredAction
    ) {
        using Grant = entities::ResourceGrantEntity;
        using Dept = service::dept::entities::DeptEntity;
        using Op = ruvia::db_binary_operator;

        const auto userMatch = ruvia::db_expr::binary(
            ruvia::db_expr::binary(Grant::column<"subject_type">("g").to_expr(), Op::equal, ruvia::db_expr::value("user")),
            Op::and_,
            ruvia::db_expr::binary(Grant::column<"subject_id">("g").to_expr(), Op::equal, sql::uuid(actor.userId))
        );
        ruvia::db_expr subjectMatch = userMatch;
        if (!actor.departmentPath.empty()) {
            const auto deptMatch = ruvia::db_expr::binary(
                ruvia::db_expr::binary(Grant::column<"subject_type">("g").to_expr(), Op::equal, ruvia::db_expr::value("dept")),
                Op::and_,
                ruvia::db_expr::binary(
                    Dept::column<"id">("d").to_expr().is_not_null(),
                    Op::and_,
                    ruvia::db_expr::call("starts_with", { ruvia::db_expr::value(actor.departmentPath), Dept::column<"materialized_path">("d").to_expr() }).is_true()
                )
            );
            subjectMatch = ruvia::db_expr::binary(userMatch, Op::or_, deptMatch);
        }
        ruvia::db_query ids;
        ids.select({ (Grant::column<"resource_id">("g").to_expr()).cast(ruvia::db_data_type::text) })
            .from(Grant::table_name(), "g")
            .join(ruvia::db_join_type::left, Dept::table_name(), "d", Grant::column<"subject_type">("g").to_expr() == ruvia::db_expr::value("dept") && Dept::column<"id">("d").to_expr() == Grant::column<"subject_id">("g").to_expr() && Dept::column<"deleted_at">("d").is_null())
            .where(Grant::column<"resource_type">("g").to_expr() == ruvia::db_expr::value(resourceType))
            .and_where(actionsMatchExpr(Grant::column<"actions">("g").to_expr(), requiredAction).is_true())
            .and_where(subjectMatch.is_true());
        return ids;
    }

    template <typename Source>
    static ruvia::task<bool> hasAccess(
        Source& source,
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    ) {
        if (actor.superadmin) {
            co_return true;
        }
        if (resourceId.empty()) {
            co_return false;
        }
        using Grant = entities::ResourceGrantEntity;
        using Dept = service::dept::entities::DeptEntity;
        using Op = ruvia::db_binary_operator;

        auto query = authorizationRepository<Grant>(source).query_builder("g");
        query.select({ { "id", Grant::column<"id">("g").to_expr() } })
            .template join<Dept>(ruvia::db_join_type::left, "d", Grant::column<"subject_type">("g").to_expr() == ruvia::db_expr::value("dept") && Dept::column<"id">("d").to_expr() == Grant::column<"subject_id">("g").to_expr() && Dept::column<"deleted_at">("d").is_null())
            .where(Grant::column<"resource_type">("g").to_expr() == ruvia::db_expr::value(resourceType))
            .and_where(Grant::column<"resource_id">("g").to_expr() == ruvia::db_expr::value(resourceId))
            .and_where(actionsMatchExpr(Grant::column<"actions">("g").to_expr(), requiredAction).is_true());

        auto subjectMatch = ruvia::db_expr::binary(
            ruvia::db_expr::binary(Grant::column<"subject_type">("g").to_expr(), Op::equal, ruvia::db_expr::value("user")),
            Op::and_,
            ruvia::db_expr::binary(Grant::column<"subject_id">("g").to_expr(), Op::equal, sql::uuid(actor.userId))
        );
        if (!actor.departmentPath.empty()) {
            const auto deptMatch = ruvia::db_expr::binary(
                ruvia::db_expr::binary(Grant::column<"subject_type">("g").to_expr(), Op::equal, ruvia::db_expr::value("dept")),
                Op::and_,
                ruvia::db_expr::binary(
                    Dept::column<"id">("d").to_expr().is_not_null(),
                    Op::and_,
                    ruvia::db_expr::call("starts_with", { ruvia::db_expr::value(actor.departmentPath), Dept::column<"materialized_path">("d").to_expr() }).is_true()
                )
            );
            subjectMatch = ruvia::db_expr::binary(subjectMatch, Op::or_, deptMatch);
        }
        query.and_where(subjectMatch.is_true()).limit(1);
        co_return co_await query.get_exists();
    }

    template <typename Context>
    static ruvia::task<void> requireAccess(
        Context& c,
        std::string_view userId,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    ) {
        const auto actor = co_await loadActor(c, userId);
        if (!co_await hasAccess(c, actor, resourceType, resourceId, requiredAction)) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限访问该资源", 403);
        }
    }

    static ruvia::task<void> grantCreatorManage(
        ruvia::db_transaction& tx,
        service::common::UuidV7State& uuidState,
        std::string_view actorUserId,
        std::string_view resourceType,
        std::string_view resourceId
    ) {
        if (!ruvia::uuid::try_parse(actorUserId) || resourceId.empty() || !isSupportedResourceType(resourceType)) {
            co_return;
        }
        using Grant = entities::ResourceGrantEntity;
        using Type = ruvia::db_data_type;
        const auto grantId = service::utils::nextUuid(uuidState);
        const std::array<std::string_view, 7> cols{
            Grant::column_name<"id">(),
            Grant::column_name<"subject_type">(),
            Grant::column_name<"subject_id">(),
            Grant::column_name<"resource_type">(),
            Grant::column_name<"resource_id">(),
            Grant::column_name<"actions">(),
            Grant::column_name<"created_by">(),
        };
        ruvia::db_values_builder values(cols);
        values.row({
            ruvia::db_expr::value(grantId).cast(Type::uuid),
            ruvia::db_expr::value("user"),
            ruvia::db_expr::value(actorUserId).cast(Type::uuid),
            ruvia::db_expr::value(resourceType),
            ruvia::db_expr::value(resourceId),
            ruvia::db_expr::value("[\"read\",\"write\",\"control\",\"share\",\"manage\"]").cast(Type::jsonb),
            ruvia::db_expr::value(actorUserId).cast(Type::uuid),
        });
        const std::array<ruvia::borrowed_text, 4> conflictCols{ { "subject_type", "subject_id", "resource_type", "resource_id" } };
        const std::array<ruvia::db_assignment, 2> updateCols{ {
            { Grant::column_name<"actions">(), ruvia::db_expr::value("[\"read\",\"write\",\"control\",\"share\",\"manage\"]").cast(Type::jsonb) },
            { Grant::column_name<"updated_at">(), ruvia::db_expr::now() },
        } };
        auto builder = tx.template repository<Grant>().insert_builder();
        builder.insert_from(cols, values.query())
            .on_conflict({ .conflict_target_ = conflictCols, .update_set_ = updateCols });
        (void)co_await builder.execute();
    }

    template <typename Context>
    static ruvia::task<ruvia::array<ResourceGrantItemDto>> listGrants(
        Context& c,
        std::string_view actorUserId,
        std::string_view resourceType,
        std::string_view resourceId
    ) {
        if (!isSupportedResourceType(resourceType) || resourceId.empty()) {
            service::common::fail(service::common::kValidationErrorCode, "资源类型或资源 ID 无效", 400);
        }
        const auto actor = co_await loadActor(c, actorUserId);
        if (!actor.superadmin && !co_await hasAccess(c, actor, resourceType, resourceId, "manage")) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限查看资源授权", 403);
        }
        using Grant = entities::ResourceGrantEntity;
        auto query = db(c).template repository<Grant>().query_builder("g");
        query.select({
                         { "id", Grant::column<"id">("g").to_expr().cast(ruvia::db_data_type::text) },
                         { "subject_type", Grant::column<"subject_type">("g").to_expr() },
                         { "subject_id", Grant::column<"subject_id">("g").to_expr().cast(ruvia::db_data_type::text) },
                         { "resource_type", Grant::column<"resource_type">("g").to_expr() },
                         { "resource_id", Grant::column<"resource_id">("g").to_expr() },
                         { "actions", Grant::column<"actions">("g").to_expr().cast(ruvia::db_data_type::text) },
                         { "created_by", ruvia::db_expr::coalesce({ Grant::column<"created_by">("g").to_expr().cast(ruvia::db_data_type::text), ruvia::db_expr::value("") }) },
                         { "created_at", ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"created_at">("g").to_expr() }) },
                         { "updated_at", ruvia::db_expr::call("iot_utc_timestamp", { Grant::column<"updated_at">("g").to_expr() }) },
                     })
            .where(Grant::column<"resource_type">("g") == resourceType)
            .and_where(Grant::column<"resource_id">("g") == resourceId)
            .order_by(Grant::column<"subject_type">("g").to_expr())
            .add_order_by(Grant::column<"id">("g").to_expr());
        const auto rows = co_await query.get_raw_many();
        ruvia::array<ResourceGrantItemDto> items;
        for (const auto& row : rows) {
            ResourceGrantItemDto dto;
            dto.template set<"id">(row[0].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"subjectType">(row[1].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"subjectId">(row[2].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"resourceType">(row[3].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"resourceId">(row[4].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"createdBy">(row[6].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"createdAt">(row[7].template as<std::string_view>().value_or(std::string_view{}))
                .template set<"updatedAt">(row[8].template as<std::string_view>().value_or(std::string_view{}));
            auto parsedActions = ruvia::parse_json<ruvia::array<ruvia::string>>(row[5].template as<std::string_view>().value_or("[]"));
            if (parsedActions.has_value()) {
                dto.template set<"actions">(std::move(parsedActions).value());
            } else {
                dto.template set<"actions">(ruvia::array<ruvia::string>{});
            }
            items.emplace_back(std::move(dto));
        }
        co_return items;
    }

    template <typename Context>
    static ruvia::task<void> upsertGrant(Context& c, std::string_view actorUserId, const UpsertResourceGrantBody& body) {
        const auto resourceType = body.get<"resourceType">().view();
        const auto resourceId = body.get<"resourceId">().view();
        const auto subjectType = body.get<"subjectType">().view();
        const auto subjectId = body.get<"subjectId">().view();
        if (!isSupportedResourceType(resourceType) || resourceId.empty() || resourceId.size() > 128) {
            service::common::fail(service::common::kValidationErrorCode, "资源类型或资源 ID 无效", 400);
        }
        const auto actionsJson = normalizeActionsJson(body.get<"actions">());
        const auto actor = co_await loadActor(c, actorUserId);
        if (!actor.superadmin && !co_await hasAccess(c, actor, resourceType, resourceId, "manage")) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限管理资源授权", 403);
        }
        if (subjectType == "user") {
            ruvia::db_find_options opts;
            opts.where_ = sql::activeId<service::user::entities::UserEntity>(subjectId);
            if (!co_await db(c).template repository<service::user::entities::UserEntity>().exists(opts)) {
                service::common::fail(12001, "目标用户不存在", 404);
            }
        } else {
            ruvia::db_find_options opts;
            opts.where_ = sql::activeId<service::dept::entities::DeptEntity>(subjectId);
            if (!co_await db(c).template repository<service::dept::entities::DeptEntity>().exists(opts)) {
                service::common::fail(14001, "目标部门不存在", 404);
            }
        }

        using Grant = entities::ResourceGrantEntity;
        using Type = ruvia::db_data_type;
        const auto grantId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const std::array<std::string_view, 7> cols{
            Grant::column_name<"id">(),
            Grant::column_name<"subject_type">(),
            Grant::column_name<"subject_id">(),
            Grant::column_name<"resource_type">(),
            Grant::column_name<"resource_id">(),
            Grant::column_name<"actions">(),
            Grant::column_name<"created_by">(),
        };
        ruvia::db_values_builder values(cols);
        values.row({
            ruvia::db_expr::value(grantId).cast(Type::uuid),
            ruvia::db_expr::value(subjectType),
            ruvia::db_expr::value(subjectId).cast(Type::uuid),
            ruvia::db_expr::value(resourceType),
            ruvia::db_expr::value(resourceId),
            ruvia::db_expr::value(actionsJson).cast(Type::jsonb),
            ruvia::db_expr::value(actorUserId).cast(Type::uuid),
        });
        const std::array<ruvia::borrowed_text, 4> conflictCols{ { "subject_type", "subject_id", "resource_type", "resource_id" } };
        const std::array<ruvia::db_assignment, 2> updateCols{ {
            { Grant::column_name<"actions">(), ruvia::db_expr::value(actionsJson).cast(Type::jsonb) },
            { Grant::column_name<"updated_at">(), ruvia::db_expr::now() },
        } };
        auto builder = db(c).template repository<Grant>().insert_builder();
        builder.insert_from(cols, values.query())
            .on_conflict({ .conflict_target_ = conflictCols, .update_set_ = updateCols });
        (void)co_await builder.execute();
        co_await service::system::OutboxService::notifyCommitted(c);
    }

    template <typename Context>
    static ruvia::task<void> revokeGrant(Context& c, std::string_view actorUserId, const RevokeResourceGrantBody& body) {
        const auto resourceType = body.get<"resourceType">().view();
        const auto resourceId = body.get<"resourceId">().view();
        const auto subjectType = body.get<"subjectType">().view();
        const auto subjectId = body.get<"subjectId">().view();
        if (!isSupportedResourceType(resourceType) || resourceId.empty()) {
            service::common::fail(service::common::kValidationErrorCode, "资源类型或资源 ID 无效", 400);
        }
        const auto actor = co_await loadActor(c, actorUserId);
        if (!actor.superadmin && !co_await hasAccess(c, actor, resourceType, resourceId, "manage")) {
            service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限撤销资源授权", 403);
        }
        using Grant = entities::ResourceGrantEntity;
        auto removeBuilder = db(c).template repository<Grant>().delete_builder();
        removeBuilder.where(Grant::column<"subject_type">() == subjectType)
            .and_where(Grant::column<"subject_id">() == subjectId)
            .and_where(Grant::column<"resource_type">() == resourceType)
            .and_where(Grant::column<"resource_id">() == resourceId);
        if ((co_await removeBuilder.execute()).affected_rows() > 0) {
            co_await service::system::OutboxService::notifyCommitted(c);
        }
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
    static std::shared_ptr<AuthSessionCache> sessionCache(Context& c) {
        try {
            return c.template worker_state<std::shared_ptr<AuthSessionCache>>();
        } catch (const std::logic_error&) {
            return nullptr;
        }
    }

    static bool isCachedSessionRevoked(ruvia::context& c, const service::middleware::AuthenticatedUser& user) {
        if (const auto cache = sessionCache(c)) {
            return cache->isKnownRevoked(user.userId, user.sessionId, user.tokenVersion == 0 && user.authEpoch == 0 ? 0 : user.authEpoch);
        }
        return false;
    }

    template <typename Context>
    ruvia::task<void> verifyActiveSession(Context& c, service::middleware::AccessTokenCheck& check) {
        if (!ruvia::uuid::try_parse(check.sessionId) || !ruvia::uuid::try_parse(check.userId)) {
            service::common::fail(service::common::kTokenInvalidErrorCode, "Token 无效", 401);
        }
        const auto cache = sessionCache(c);
        if (cache) {
            if (const auto cachedEpoch = cache->lookupVerified(check.sessionId, check.userId, check.tokenVersion)) {
                check.authEpoch = *cachedEpoch;
                co_return;
            }
        }
        using Session = entities::AuthSessionEntity;
        using User = service::user::entities::UserEntity;
        auto query = db(c).template repository<Session>().query_builder("s");
        query.select({ { "id", Session::column<"id">("s").to_expr().cast(ruvia::db_data_type::text) } })
            .template join<User>(ruvia::db_join_type::inner, "u", User::column<"id">("u").to_expr() == Session::column<"user_id">("s").to_expr())
            .where(Session::column<"id">("s").to_expr() == sql::uuid(check.sessionId))
            .and_where(Session::column<"user_id">("s").to_expr() == sql::uuid(check.userId))
            .and_where(Session::column<"revoked_at">("s").is_null())
            .and_where(Session::column<"expires_at">("s").to_expr() > ruvia::pg_expr::clock_timestamp())
            .and_where(User::column<"deleted_at">("u").is_null())
            .and_where(User::column<"status">("u") == "enabled")
            .and_where(User::column<"token_version">("u").to_expr() == ruvia::db_expr::value(check.tokenVersion))
            .limit(1);
        if (!co_await query.get_exists()) {
            if (cache) {
                cache->recordRevokedSession(check.sessionId);
            }
            service::common::fail(service::common::kTokenInvalidErrorCode, "Token 已失效", 401);
        }
        if (cache) {
            cache->storeVerified(check.sessionId, check.userId, check.tokenVersion);
            check.authEpoch = cache->epochFor(check.userId);
        }
    }

    template <typename Context>
    static ruvia::task<void> requirePermission(Context& c, std::string_view userId, std::string_view permission) {
        auto granted = [&c, userId, permission]() -> ruvia::task<bool> {
            auto query = enabledRoles(c, userId);
            query.template join<service::user::entities::UserEntity>(ruvia::db_join_type::inner, "u", service::user::entities::UserEntity::column<"id">().with_alias("u").to_expr() == service::user::entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr())
                .and_where(service::user::entities::UserEntity::column<"status">().with_alias("u") == "enabled" && service::user::entities::UserEntity::column<"deleted_at">().with_alias("u").is_null())
                .and_where(service::role::entities::RoleEntity::column<"code">().with_alias("r") == "superadmin" || ruvia::pg_expr::json_has_key(service::role::entities::RoleEntity::column<"permissions">().with_alias("r").to_expr(), "*") || ruvia::pg_expr::json_has_key(service::role::entities::RoleEntity::column<"permissions">().with_alias("r").to_expr(), permission));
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
        const std::string clientIp = resolveClientIpSafe(c);
        const std::string ipScope = "ip:" + clientIp;
        const std::string pairScope = "ip-user:" + clientIp + ":" + username;
        if (co_await limiter_.lockedKey(c, entities::LoginFailureCounter::key(ipScope), LoginRateLimiter::ipLimit) ||
            co_await limiter_.lockedKey(c, entities::LoginFailureCounter::key(pairScope), LoginRateLimiter::limit)) {
            service::common::fail(kLoginRateLimitedErrorCode, "登录失败次数过多，请 15 分钟后再试", 429);
        }

        ruvia::db_find_options options;
        options.where_ = service::user::entities::UserEntity::column<"username">() == username &&
            service::user::entities::UserEntity::column<"deleted_at">().is_null();
        const auto user = co_await db(c).template repository<service::user::entities::UserEntity>().find_first(options);

        if (!user || !(co_await service::utils::comparePasswordAsync(c.worker(), password, std::string(user->template get<"password_hash">()), c.stop_token()))) {
            const int ipFailures = co_await limiter_.failure(c, ipScope);
            const int pairFailures = co_await limiter_.failure(c, pairScope);
            const int remaining = std::min(LoginRateLimiter::ipLimit - ipFailures, LoginRateLimiter::limit - pairFailures);
            const auto message = remaining > 0 ? "用户名或密码错误，还剩 " +
                    std::to_string(remaining) + " 次尝试机会"
                                               : "登录失败次数过多，请 15 分钟后再试";
            if (remaining > 0) {
                service::common::fail(kInvalidCredentialsErrorCode, message, 401);
            }
            service::common::fail(kLoginRateLimitedErrorCode, message, 429);
        }

        if (user->template get<"status">() != "enabled") {
            service::common::fail(11002, "用户已被禁用", 403);
        }
        co_await limiter_.clear(c, pairScope);

        const std::string userId(user->template get<"id">());
        const std::string nickname(user->template is_null<"nickname">() ? std::string_view{} : user->template get<"nickname">());
        const std::string status(user->template get<"status">());
        const std::int64_t tokenVersion = user->template get<"token_version">();
        const auto sessionId = service::utils::nextUuid(c.template worker_state<service::common::UuidV7State>());
        const JwtPayload payload{ userId, username, {}, sessionId, tokenVersion };
        const auto accessToken = AuthTokenService::signAccessToken(c, payload);
        const auto refreshToken = AuthTokenService::signRefreshToken(c, payload);
        const auto refreshHash = service::utils::sha256Hex(refreshToken);
        const auto refreshDuration = AuthTokenService::duration(
            c.env().get("JWT_REFRESH_EXPIRES_IN").value_or(""),
            std::chrono::hours(24 * 30),
            "JWT_REFRESH_EXPIRES_IN"
        );
        const std::string userAgent = trimmedHeader(c, "User-Agent");

        using Session = entities::AuthSessionEntity;
        using Type = ruvia::db_data_type;
        const std::vector<ruvia::pg_named_argument> secsArg{
            { "secs", (ruvia::db_expr::value(static_cast<double>(refreshDuration.count()))).cast(Type::double_) }
        };
        const auto expiresExpr = ruvia::db_expr::binary(ruvia::pg_expr::clock_timestamp(), ruvia::db_binary_operator::add, ruvia::pg_expr::call("make_interval", {}, secsArg));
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
        auto insertSession = db(c).template repository<Session>().insert_builder();
        insertSession.insert_from(cols, values.query());
        (void)co_await insertSession.execute();

        if (const auto cache = sessionCache(c)) {
            cache->storeVerified(sessionId, userId, tokenVersion);
        }

        LoginResultDto result;
        result.set<"token">(accessToken)
            .template set<"refreshToken">(refreshToken)
            .template set<"user">(co_await buildUser(c, userId, username, nickname, status));
        co_return result;
    }

    template <typename Context>
    ruvia::task<LoginResultDto> refresh(Context& c, const RefreshBody& body) {
        const std::string clientIp = resolveClientIpSafe(c);
        const auto rateKey = entities::LoginFailureCounter::refreshKey(clientIp);
        if (co_await limiter_.lockedKey(c, rateKey, LoginRateLimiter::refreshLimit)) {
            service::common::fail(kLoginRateLimitedErrorCode, "刷新请求过于频繁，请稍后再试", 429);
        }

        const std::string rawToken(body.get<"refreshToken">().view());
        JwtPayload payload;
        bool verifiedToken = false;
        try {
            payload = AuthTokenService::verifyRefreshToken(c, rawToken);
            verifiedToken = true;
        } catch (...) {
            verifiedToken = false;
        }
        if (!verifiedToken) {
            (void)co_await limiter_.incrementKey(c, rateKey, LoginRateLimiter::refreshWindowMilliseconds);
            service::common::fail(service::common::kTokenInvalidErrorCode, "刷新令牌无效", 401);
        }

        const auto presentedHash = service::utils::sha256Hex(rawToken);
        using Session = entities::AuthSessionEntity;
        using User = service::user::entities::UserEntity;
        using Type = ruvia::db_data_type;

        struct RotatedSession {
            JwtPayload claims;
            std::string nickname;
            std::string status;
            std::string accessToken;
            std::string refreshToken;
        };
        enum class RefreshFailure { Missing,
                                    Invalid,
                                    Conflict };
        using RefreshResult = std::variant<RotatedSession, RefreshFailure>;

        // Return rejections rather than throwing so any revocation commits before the 401.
        const auto rotation = co_await db(c).in_transaction([&c, &payload, &presentedHash](ruvia::db_transaction& tx) -> ruvia::task<RefreshResult> {
            auto sessionBuilder = tx.repository<Session>().query_builder("s");
            sessionBuilder.select({
                                      { "user_id", Session::column<"user_id">("s").to_expr().cast(Type::text) },
                                      { "refresh_token_hash", Session::column<"refresh_token_hash">("s").to_expr() },
                                      { "revoked", Session::column<"revoked_at">("s").is_not_null() },
                                      { "expired", Session::column<"expires_at">("s").to_expr() <= ruvia::pg_expr::clock_timestamp() },
                                  })
                .where(Session::column<"id">("s").to_expr() == sql::uuid(payload.sessionId))
                .lock({ .mode_ = ruvia::db_row_lock::update });
            const auto sessionRows = co_await sessionBuilder.get_raw_many();
            if (sessionRows.empty()) {
                co_return RefreshFailure::Missing;
            }

            const auto& sessionRow = sessionRows.front();
            const auto sessionUserId = sessionRow[0].template as<std::string_view>().value_or(std::string_view{});
            const auto storedHash = sessionRow[1].template as<std::string_view>().value_or(std::string_view{});
            const bool isRevoked = sessionRow[2].template as<bool>().value_or(false);
            const bool isExpired = sessionRow[3].template as<bool>().value_or(false);

            ruvia::db_find_options userOptions;
            userOptions.where_ = sql::activeId<User>(payload.userId);
            const auto user = co_await tx.repository<User>().find_first(userOptions);

            const bool validUser = user && user->template get<"status">() == "enabled" &&
                user->template get<"token_version">() == payload.tokenVersion;
            if (isRevoked || isExpired || !validUser ||
                sessionUserId != payload.userId || storedHash != presentedHash) {
                co_await revokeSessionOnRefreshFailure(tx, payload.sessionId);
                co_return RefreshFailure::Invalid;
            }

            JwtPayload next{ user->template get<"id">(), user->template get<"username">(), {}, payload.sessionId, user->template get<"token_version">() };
            auto nextAccess = AuthTokenService::signAccessToken(c, next);
            auto nextRefresh = AuthTokenService::signRefreshToken(c, next);
            const auto nextHash = service::utils::sha256Hex(nextRefresh);
            const auto refreshDuration = AuthTokenService::duration(
                c.env().get("JWT_REFRESH_EXPIRES_IN").value_or(""),
                std::chrono::hours(24 * 30),
                "JWT_REFRESH_EXPIRES_IN"
            );
            const std::vector<ruvia::pg_named_argument> secsArg{
                { "secs", (ruvia::db_expr::value(static_cast<double>(refreshDuration.count()))).cast(Type::double_) }
            };
            const auto expiresExpr = ruvia::db_expr::binary(ruvia::pg_expr::clock_timestamp(), ruvia::db_binary_operator::add, ruvia::pg_expr::call("make_interval", {}, secsArg));

            auto casUpdate = tx.repository<Session>().update_builder();
            casUpdate
                .set(Session::column<"refresh_token_hash">().set(nextHash))
                .set(Session::column<"expires_at">().set(expiresExpr))
                .set(Session::column<"updated_at">().set_now())
                .where(Session::column<"id">().to_expr() == sql::uuid(payload.sessionId))
                .and_where(Session::column<"refresh_token_hash">() == presentedHash)
                .and_where(Session::column<"revoked_at">().is_null());
            if ((co_await casUpdate.execute()).affected_rows() != 1) {
                co_await revokeSessionOnRefreshFailure(tx, payload.sessionId);
                co_return RefreshFailure::Conflict;
            }
            co_return RotatedSession{
                std::move(next),
                user->template is_null<"nickname">() ? std::string{} : user->template get<"nickname">(),
                user->template get<"status">(),
                std::move(nextAccess),
                std::move(nextRefresh),
            };
        });

        if (const auto* failure = std::get_if<RefreshFailure>(&rotation)) {
            std::string_view message = "刷新令牌无效";
            if (*failure != RefreshFailure::Missing) {
                if (const auto cache = sessionCache(c)) {
                    cache->applyRevocation("session", payload.sessionId);
                }
                co_await publishSessionRevocation(c, payload.sessionId);
                message = *failure == RefreshFailure::Conflict ? "刷新令牌并发冲突，会话已注销" : "刷新令牌无效或已失效";
            }
            (void)co_await limiter_.incrementKey(c, rateKey, LoginRateLimiter::refreshWindowMilliseconds);
            service::common::fail(service::common::kTokenInvalidErrorCode, message, 401);
        }

        const auto& session = std::get<RotatedSession>(rotation);
        const auto& claims = session.claims;
        if (const auto cache = sessionCache(c)) {
            cache->storeVerified(claims.sessionId, claims.userId, claims.tokenVersion);
        }

        LoginResultDto result;
        result.set<"token">(session.accessToken)
            .template set<"refreshToken">(session.refreshToken)
            .template set<"user">(co_await buildUser(c, claims.userId, claims.username, session.nickname, session.status));
        co_return result;
    }

    template <typename Context>
    ruvia::task<void> logout(Context& c) {
        const auto token = ruvia::extract_bearer_token(c.request().header("Authorization").value_or(""));
        if (!token) {
            co_return;
        }
        JwtPayload payload;
        try {
            payload = AuthTokenService::verifyAccessToken(c, *token);
        } catch (...) {
            co_return;
        }
        using Session = entities::AuthSessionEntity;
        const ruvia::db_assignment revokeCols[]{
            { Session::column_name<"revoked_at">(), ruvia::db_expr::now() },
            { Session::column_name<"updated_at">(), ruvia::db_expr::now() },
        };
        (void)co_await db(c).template repository<Session>().update(
            Session::column<"id">() == payload.sessionId &&
                Session::column<"user_id">() == payload.userId &&
                Session::column<"revoked_at">().is_null(),
            revokeCols
        );
        if (const auto cache = sessionCache(c)) {
            cache->applyRevocation("session", payload.sessionId);
        }
        co_await publishSessionRevocation(c, payload.sessionId);
    }

    template <typename Context>
    ruvia::task<AuthUserInfoDto> current(Context& c, std::string_view userId) {
        ruvia::db_find_options options;
        options.where_ = sql::activeId<service::user::entities::UserEntity>(userId);
        const auto user = co_await db(c).template repository<service::user::entities::UserEntity>().find_first(options);
        if (!user) {
            service::common::fail(11008, "用户不存在", 404);
        }
        if (user->template get<"status">() != "enabled") {
            service::common::fail(11002, "用户已被禁用", 403);
        }
        co_return co_await buildUser(c, userId, user->template get<"username">(), user->template is_null<"nickname">() ? std::string_view{} : std::string_view(user->template get<"nickname">()), user->template get<"status">());
    }

    template <typename Source>
    static ruvia::task<bool> isSuperAdmin(Source& source, std::string_view userId) {
        if (userId.empty()) {
            co_return false;
        }
        auto query = enabledRoles(source, userId);
        query.and_where(service::role::entities::RoleEntity::column<"code">() == service::role::kSuperAdminRoleCode);
        co_return co_await query.get_exists();
    }

  private:
    static ruvia::task<void> revokeSessionOnRefreshFailure(ruvia::db_transaction& tx, std::string_view sessionId) {
        using Session = entities::AuthSessionEntity;
        const ruvia::db_assignment revokeCols[]{
            { Session::column_name<"revoked_at">(), ruvia::db_expr::now() },
            { Session::column_name<"updated_at">(), ruvia::db_expr::now() },
        };
        (void)co_await tx.repository<Session>().update(
            Session::column<"id">() == sessionId && Session::column<"revoked_at">().is_null(),
            revokeCols
        );
    }

    template <typename Context>
    static std::string resolveClientIpSafe(Context& c) {
        try {
            return service::common::clientIp(c);
        } catch (const std::logic_error&) {
            return "127.0.0.1";
        }
    }

    template <typename Context>
    static std::string trimmedHeader(Context& c, std::string_view name) {
        const auto value = c.request().header(name).value_or("");
        constexpr std::size_t kMaxLength = 512;
        return std::string(value.substr(0, kMaxLength));
    }

    template <typename Context>
    static ruvia::task<void> publishSessionRevocation(Context& c, std::string_view sessionId) {
        try {
            const auto& identity = c.template worker_state<std::optional<service::common::WorkerIdentity>>();
            if (!identity) {
                co_return;
            }
            const auto payload = service::message::live::encodeAuthRevoke("session", sessionId);
            (void)co_await redis(c).command("PUBLISH", service::message::live::authRevokeChannel(identity->channels), payload);
        } catch (const std::exception& error) {
            LOG_WARN << "publish session revocation failed: " << error.what();
        }
    }

    template <typename Source>
    static ruvia::db_query_builder<service::role::entities::RoleEntity>
    enabledRoles(Source& source, std::string_view userId) {
        auto query = authorizationRepository<service::role::entities::RoleEntity>(source).query_builder("r");
        query.template join<service::user::entities::UserRoleEntity>(ruvia::db_join_type::inner, "ur", service::user::entities::UserRoleEntity::column<"role_id">().with_alias("ur").to_expr() == service::role::entities::RoleEntity::column<"id">().with_alias("r").to_expr())
            .where(service::user::entities::UserRoleEntity::column<"user_id">().with_alias("ur").to_expr() == userId)
            .and_where(service::role::entities::RoleEntity::column<"status">() == "enabled" && service::role::entities::RoleEntity::column<"deleted_at">().is_null());
        return query;
    }

    template <typename Context>
    ruvia::task<AuthUserInfoDto> buildUser(Context& c, std::string_view userId, std::string_view username, std::string_view nickname, std::string_view status) {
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

        constexpr char kPermissionColumn[] = "permission";
        auto permissionQuery = enabledRoles(c, userId);
        const std::array<ruvia::pg_source_column, 1> sourceColumns1{ { { .name_ = kPermissionColumn } } };
        ruvia::pg_query_builder(permissionQuery.select({ { kPermissionColumn, ruvia::db_expr::table_column("p", kPermissionColumn) } })
                                    .distinct())
            .join_function(ruvia::pg_join_type::cross, ruvia::db_expr::call("jsonb_array_elements_text", { service::role::entities::RoleEntity::column<"permissions">().with_alias("r").to_expr() }), "p", {}, { .lateral_ = true, .columns_ = sourceColumns1 })
            .builder()
            .order_by(ruvia::db_expr::table_column("p", kPermissionColumn));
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
