#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <ruvia/app.h>
#include <ruvia/binary_text_encoding.h>
#include <ruvia/context.h>
#include <ruvia/crypto.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/decimal_text.h>
#include <ruvia/jwt.h>
#include <ruvia/task.h>

#include "service/common/http.h"
#include "service/common/uuid.h"
#include "service/middleware/auth.h"
#include "service/modules/system/auth/auth.error.h"
#include "service/modules/system/auth/auth.types.h"
#include "service/utils/json.h"
#include "service/utils/text.h"

namespace service::auth {

class AuthSessionCache final {
  public:
    using Clock = std::chrono::steady_clock;

    static constexpr std::size_t kMaxEntries = 8192;
    static constexpr auto kCacheTtl = std::chrono::seconds(15);
    static constexpr auto kTombstoneTtl = std::chrono::seconds(120);

    struct Verification final {
        std::uint64_t userEpoch;
        std::uint64_t invalidation;
        Clock::time_point started;
    };

    [[nodiscard]] Verification beginVerification(std::string_view userId) const {
        return { epochFor(userId), invalidation_, Clock::now() };
    }

    void applyRevocation(std::string_view kind, std::string_view targetId) {
        if (kind == "invalidate") {
            ++invalidation_;
            sessions_.clear();
        } else if (kind == "all") {
            globalEpoch_ = ++sequence_;
            userEpochs_.clear();
            sessions_.clear();
        } else if (kind == "user" && !targetId.empty()) {
            // 迟到或重投的用户事件只能使正缓存失效，不能把新版本的会话写成永久撤销。
            userEpochs_.insert_or_assign(std::string(targetId), ++sequence_);
            std::erase_if(sessions_, [targetId](const auto& entry) {
                return entry.second.userId == targetId;
            });
        } else if (kind == "session" && !targetId.empty()) {
            const std::string id(targetId);
            sessions_.erase(id);
            const auto now = Clock::now();
            if (revokedSessions_.size() >= kMaxEntries) {
                std::erase_if(revokedSessions_, [now](const auto& entry) {
                    return entry.second <= now;
                });
                if (revokedSessions_.size() >= kMaxEntries) {
                    ++invalidation_;
                    revokedSessions_.erase(revokedSessions_.begin());
                }
            }
            revokedSessions_.insert_or_assign(id, now + kTombstoneTtl);
        }
    }

    [[nodiscard]] std::uint64_t epochFor(std::string_view userId) const {
        const auto found = userEpochs_.find(std::string(userId));
        return found == userEpochs_.end() ? globalEpoch_ : found->second;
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

    // 仅接受同一验证窗口内的 DB 结果；包括重连时清缓存及挂起期间到达的撤销。
    [[nodiscard]] bool storeVerified(const Verification& check, std::string_view sessionId, std::string_view userId, std::int64_t tokenVersion, Clock::duration remaining) {
        const auto expiresAt = check.started + (std::min)(Clock::duration(kCacheTtl), remaining);
        if (check.invalidation != invalidation_ || isKnownRevoked(userId, sessionId, check.userEpoch) || Clock::now() >= expiresAt) {
            return false;
        }
        if (sessions_.size() >= kMaxEntries) {
            sessions_.clear();
        }
        sessions_.insert_or_assign(std::string(sessionId), Entry{ std::string(userId), tokenVersion, expiresAt });
        return true;
    }

  private:
    struct Entry final {
        std::string userId;
        std::int64_t tokenVersion{};
        Clock::time_point expiresAt{};
    };

    std::uint64_t sequence_{ 1 };
    std::uint64_t invalidation_{};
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
        std::string rotationId;
        if (type == "refresh") {
            // 同一秒内轮换也必须产生不同的刷新令牌。
            std::array<std::byte, 16> bytes{};
            if (!ruvia::fill_random_bytes(bytes)) {
                throw std::runtime_error("failed to generate refresh token identity");
            }
            rotationId = ruvia::encode_lower_hex(bytes);
            options.id_ = rotationId;
        }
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
            const auto tokenVersion = ruvia::parse_integer<std::int64_t>(*ver);
            if (!tokenVersion || *tokenVersion < 0) {
                throw JwtInvalidError("invalid token version");
            }
            JwtPayload result;
            result.userId = std::string(*id);
            result.username = std::string(*username);
            result.sessionId = std::string(*sid);
            result.tokenVersion = *tokenVersion;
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

    static std::string normalizeActionsJson(const ruvia::model_array<ruvia::model_string>& actions) {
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

    [[nodiscard]] static ruvia::db_predicate actionsMatchExpr(const ruvia::db_expr& actionsCol, std::string_view requiredAction);

    static ruvia::task<AclActor> loadActor(ruvia::db_executor database, std::string_view userId);
    static ruvia::task<AclActor> loadActor(ruvia::db_transaction& transaction, std::string_view userId);

    template <typename Source>
        requires(!std::is_same_v<std::remove_cvref_t<Source>, ruvia::db_executor> && !std::is_same_v<std::remove_cvref_t<Source>, ruvia::db_transaction>)
    static ruvia::task<AclActor> loadActor(Source& source, std::string_view userId) {
        return loadActor(db(source), userId);
    }

    // 返回按用户/部门继承的 resource_id、actions，供设备或分组继续组合查询。
    static ruvia::db_query matchingGrants(std::string_view userId, std::string_view departmentPath, std::string_view resourceType);
    static ruvia::task<std::unordered_set<std::string>> accessibleIds(
        ruvia::db_executor database,
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view requiredAction
    );

    struct Share final {
        std::string subjectType;
        std::string subjectId;
        std::string accessLevel;
    };

    static ruvia::db_query shareTargets(const ruvia::db_query& owner);
    static ruvia::db_query shares(std::string_view resourceType);
    static ruvia::task<void> replaceShares(ruvia::db_transaction& tx, service::common::UuidV7State& uuidState, std::string_view resourceType, std::string_view resourceId, std::string_view actorUserId, const std::vector<Share>& shares);

    [[nodiscard]] static ruvia::db_query accessibleIdsQuery(
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view requiredAction
    );

    static ruvia::task<bool> hasAccess(
        ruvia::db_executor database,
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    );

    static ruvia::task<bool> hasAccess(
        ruvia::db_transaction& transaction,
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    );

    template <typename Source>
        requires(!std::is_same_v<std::remove_cvref_t<Source>, ruvia::db_executor> && !std::is_same_v<std::remove_cvref_t<Source>, ruvia::db_transaction>)
    static ruvia::task<bool> hasAccess(
        Source& source,
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    ) {
        return hasAccess(db(source), actor, resourceType, resourceId, requiredAction);
    }

    static ruvia::task<void> requireAccess(
        ruvia::db_executor database,
        std::string_view userId,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    );

    template <typename Context>
        requires(!std::is_same_v<std::remove_cvref_t<Context>, ruvia::db_executor>)
    static ruvia::task<void> requireAccess(
        Context& c,
        std::string_view userId,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    ) {
        return requireAccess(db(c), userId, resourceType, resourceId, requiredAction);
    }

    static ruvia::task<void> grantCreatorManage(
        ruvia::db_transaction& tx,
        service::common::UuidV7State& uuidState,
        std::string_view actorUserId,
        std::string_view resourceType,
        std::string_view resourceId
    );

    static ruvia::task<ruvia::model_array<ResourceGrantItemDto>> listGrants(
        ruvia::context& c,
        std::string_view actorUserId,
        std::string_view resourceType,
        std::string_view resourceId
    );

    static ruvia::task<void> upsertGrant(
        ruvia::context& c,
        std::string_view actorUserId,
        const UpsertResourceGrantBody& body
    );

    static ruvia::task<void> revokeGrant(
        ruvia::context& c,
        std::string_view actorUserId,
        const RevokeResourceGrantBody& body
    );
};

class AuthService final {
  public:
    template <typename Context>
    static std::shared_ptr<AuthSessionCache> sessionCache(Context& c) {
        try {
            return c.template worker_state<std::shared_ptr<AuthSessionCache>>();
        } catch (const std::logic_error&) {
            return nullptr;
        }
    }

    static bool isCachedSessionRevoked(ruvia::context& c, const service::middleware::AuthenticatedUser& user);

    static ruvia::task<void> verifyActiveSession(ruvia::context& c, service::middleware::AccessTokenCheck& check);
    static ruvia::task<void> verifyActiveSession(ruvia::upgraded_context& c, service::middleware::AccessTokenCheck& check);

    static ruvia::task<void> requirePermission(
        service::middleware::RequestContext& c,
        std::string_view userId,
        std::string_view permission
    );

    static ruvia::task<LoginResultDto> login(ruvia::context& c, const LoginBody& body);
    static ruvia::task<LoginResultDto> refresh(ruvia::context& c, const RefreshBody& body);
    static ruvia::task<void> logout(ruvia::context& c);

    static ruvia::task<AuthUserInfoDto> current(ruvia::context& c, std::string_view userId);
    static ruvia::task<AuthUserInfoDto> current(service::middleware::RequestContext& c, std::string_view userId);

    static ruvia::task<void> revokeUserSessions(ruvia::db_transaction& tx, service::common::UuidV7State& state, std::string_view userId);
    static void invalidateLocal(ruvia::context& c, std::string_view kind, std::string_view targetId);
};

} // namespace service::auth
